package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// validWorkerEnv sets the environment a node worker needs and returns the
// matching command-line arguments without any of the optional overrides.
func validWorkerEnv(t *testing.T) []string {
	t.Helper()
	t.Setenv("EXECNOOK_NODE_ID", "")
	t.Setenv("EXECNOOK_DISK_ID", "")
	t.Setenv("EXECNOOK_CONTROL_PLANE", "")
	t.Setenv("EXECNOOK_WORKER_TOKEN", "node-token")
	t.Setenv("EXECNOOK_POSTGRES_DSN", "postgres://execnook@db.internal/execnook")
	t.Setenv("EXECNOOK_S3_ENDPOINT", "")
	return []string{
		"-node", "worker-01",
		"-disk-id", "xfs-volume-01",
		"-workspace-root", "/srv/execnook-workspaces",
		"-state-dir", "/srv/execnook-node-state",
		"-control-plane", "https://api.execnook.internal",
	}
}

func TestWorkerHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := runWorker(context.Background(), []string{"-h"}, &stdout, &stderr); code != 0 {
		t.Fatalf("worker help exited with %d: %s", code, stderr.String())
	}
	for _, want := range []string{"-node", "-disk-id", "-workspace-root", "-state-dir", "-control-plane", "-interval", "-once"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("worker help does not mention %s: %s", want, stderr.String())
		}
	}
}

func TestWorkerUsageMentionsWorker(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{}, &stdout, &stderr); code != 2 {
		t.Fatalf("run without a command exited with %d", code)
	}
	if !strings.Contains(stderr.String(), "worker") {
		t.Fatalf("top-level usage does not list the worker command: %s", stderr.String())
	}
}

// TestWorkerCommandRefusesIncompleteConfiguration checks the exit code and the
// message for every missing prerequisite. No Docker, database or control plane
// is contacted: the configuration is refused first.
func TestWorkerCommandRefusesIncompleteConfiguration(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(t *testing.T, args []string) []string
		want   string
	}{
		{
			name: "no worker id",
			mutate: func(t *testing.T, args []string) []string {
				return dropFlag(args, "-node")
			},
			want: "worker id",
		},
		{
			name: "worker id with a path separator",
			mutate: func(t *testing.T, args []string) []string {
				return replaceFlag(args, "-node", "bad/id")
			},
			want: "worker id",
		},
		{
			name: "no disk id",
			mutate: func(t *testing.T, args []string) []string {
				return dropFlag(args, "-disk-id")
			},
			want: "disk id",
		},
		{
			name: "no workspace root",
			mutate: func(t *testing.T, args []string) []string {
				return dropFlag(args, "-workspace-root")
			},
			want: "-workspace-root",
		},
		{
			name: "relative workspace root",
			mutate: func(t *testing.T, args []string) []string {
				return replaceFlag(args, "-workspace-root", "workspaces")
			},
			want: "-workspace-root",
		},
		{
			name: "no state directory",
			mutate: func(t *testing.T, args []string) []string {
				return dropFlag(args, "-state-dir")
			},
			want: "-state-dir",
		},
		{
			name: "no control plane",
			mutate: func(t *testing.T, args []string) []string {
				return dropFlag(args, "-control-plane")
			},
			want: "control-plane",
		},
		{
			name: "no node token",
			mutate: func(t *testing.T, args []string) []string {
				t.Setenv("EXECNOOK_WORKER_TOKEN", "")
				return args
			},
			want: "EXECNOOK_WORKER_TOKEN",
		},
		{
			name: "no database",
			mutate: func(t *testing.T, args []string) []string {
				t.Setenv("EXECNOOK_POSTGRES_DSN", "")
				return args
			},
			want: "EXECNOOK_POSTGRES_DSN",
		},
		{
			name: "zero interval",
			mutate: func(t *testing.T, args []string) []string {
				return append(args, "-interval", "0s")
			},
			want: "-interval",
		},
		{
			name: "positional argument",
			mutate: func(t *testing.T, args []string) []string {
				return append(args, "extra")
			},
			want: "positional",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := tc.mutate(t, validWorkerEnv(t))
			var stdout, stderr bytes.Buffer
			if code := runWorker(context.Background(), args, &stdout, &stderr); code != 2 {
				t.Fatalf("exit code = %d, want 2 (stderr %q)", code, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("stderr %q does not mention %q", stderr.String(), tc.want)
			}
		})
	}
}

func TestWorkerConfigValidate(t *testing.T) {
	valid := nodeWorkerConfig{
		NodeID:        "worker-07",
		DiskID:        "xfs-volume-07",
		WorkspaceRoot: "/srv/execnook-workspaces",
		StateDir:      "/srv/execnook-node-state",
		ControlPlane:  "https://api.execnook.internal",
		Token:         "node-token",
		DSN:           "postgres://execnook@db.internal/execnook",
		Interval:      time.Second,
	}
	if err := valid.validate(); err != nil {
		t.Fatalf("valid configuration rejected: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*nodeWorkerConfig)
	}{
		{"empty node", func(c *nodeWorkerConfig) { c.NodeID = "" }},
		{"node with path separator", func(c *nodeWorkerConfig) { c.NodeID = "worker/01" }},
		{"empty disk", func(c *nodeWorkerConfig) { c.DiskID = "" }},
		{"disk with query mark", func(c *nodeWorkerConfig) { c.DiskID = "disk?x" }},
		{"relative workspace root", func(c *nodeWorkerConfig) { c.WorkspaceRoot = "srv/workspaces" }},
		{"relative state dir", func(c *nodeWorkerConfig) { c.StateDir = "state" }},
		{"empty control plane", func(c *nodeWorkerConfig) { c.ControlPlane = "" }},
		{"empty token", func(c *nodeWorkerConfig) { c.Token = "" }},
		{"empty dsn", func(c *nodeWorkerConfig) { c.DSN = "" }},
		{"zero interval", func(c *nodeWorkerConfig) { c.Interval = 0 }},
		{"negative interval", func(c *nodeWorkerConfig) { c.Interval = -time.Second }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			if err := cfg.validate(); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
}

func dropFlag(args []string, name string) []string {
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		if args[i] == name {
			i++
			continue
		}
		out = append(out, args[i])
	}
	return out
}

func replaceFlag(args []string, name, value string) []string {
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		if args[i] == name {
			out = append(out, name, value)
			i++
			continue
		}
		out = append(out, args[i])
	}
	return out
}

func TestWorkerLoopGatesNewSandboxWorkOnAccepting(t *testing.T) {
	var order []string
	accepting := false
	loop := workerLoop{
		interval:  time.Millisecond,
		accepting: func() bool { return accepting },
		steps: []workerStep{
			{name: "init", gated: true, run: func(context.Context) (bool, error) {
				order = append(order, "init")
				return false, nil
			}},
			{name: "cleanup", run: func(context.Context) (bool, error) {
				order = append(order, "cleanup")
				return false, nil
			}},
			{name: "execution", run: func(context.Context) (bool, error) {
				order = append(order, "execution")
				return false, nil
			}},
		},
	}

	if busy, err := loop.pass(context.Background()); err != nil || busy {
		t.Fatalf("pass while drained = (%v, %v), want (false, nil)", busy, err)
	}
	if got, want := strings.Join(order, ","), "cleanup,execution"; got != want {
		t.Fatalf("drained pass ran %q, want %q (init must wait for acceptance)", got, want)
	}

	accepting = true
	order = nil
	if busy, err := loop.pass(context.Background()); err != nil || busy {
		t.Fatalf("accepted pass = (%v, %v), want (false, nil)", busy, err)
	}
	if got, want := strings.Join(order, ","), "init,cleanup,execution"; got != want {
		t.Fatalf("accepted pass ran %q, want %q", got, want)
	}
}

func TestWorkerLoopSkipsGatedStepsWithoutGate(t *testing.T) {
	var ran []string
	loop := workerLoop{steps: []workerStep{
		{name: "init", gated: true, run: func(context.Context) (bool, error) {
			ran = append(ran, "init")
			return true, nil
		}},
		{name: "cleanup", run: func(context.Context) (bool, error) {
			ran = append(ran, "cleanup")
			return false, nil
		}},
	}}
	busy, err := loop.pass(context.Background())
	if err != nil || busy {
		t.Fatalf("pass = (%v, %v), want (false, nil)", busy, err)
	}
	if got := strings.Join(ran, ","); got != "cleanup" {
		t.Fatalf("ran %q, want only cleanup", got)
	}
}

func TestWorkerLoopReportsBusyPass(t *testing.T) {
	loop := workerLoop{steps: []workerStep{
		{name: "a", run: func(context.Context) (bool, error) { return false, nil }},
		{name: "b", run: func(context.Context) (bool, error) { return true, nil }},
		{name: "c", run: func(context.Context) (bool, error) { return false, nil }},
	}}
	busy, err := loop.pass(context.Background())
	if err != nil || !busy {
		t.Fatalf("pass = (%v, %v), want (true, nil)", busy, err)
	}
}

// TestWorkerLoopContinuesWithoutWaitingWhileBusy proves a pass that executed
// work is followed immediately by the next pass even when the interval is
// long: the loop must not idle while work is available.
func TestWorkerLoopContinuesWithoutWaitingWhileBusy(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	loop := workerLoop{
		interval: time.Hour,
		steps: []workerStep{{name: "execution", run: func(context.Context) (bool, error) {
			calls++
			if calls == 3 {
				cancel()
			}
			return calls < 3, nil
		}}},
	}
	started := time.Now()
	if err := loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if calls != 3 {
		t.Fatalf("step ran %d times, want 3", calls)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("busy loop waited %s; it must continue without the interval", elapsed)
	}
}

func TestWorkerLoopWaitsBetweenIdlePasses(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	loop := workerLoop{
		interval: 5 * time.Millisecond,
		steps: []workerStep{{name: "execution", run: func(context.Context) (bool, error) {
			calls++
			if calls == 2 {
				cancel()
			}
			return false, nil
		}}},
	}
	started := time.Now()
	if err := loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if calls != 2 {
		t.Fatalf("step ran %d times, want 2", calls)
	}
	if elapsed := time.Since(started); elapsed < 5*time.Millisecond {
		t.Fatalf("idle loop returned after %s; it must wait out the interval", elapsed)
	}
}

func TestWorkerLoopStopsWhenContextAlreadyDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	loop := workerLoop{
		interval: time.Hour,
		steps: []workerStep{{name: "execution", run: func(context.Context) (bool, error) {
			called = true
			return true, nil
		}}},
	}
	if err := loop.run(ctx); err != nil {
		t.Fatalf("run on a cancelled context returned %v", err)
	}
	if called {
		t.Fatal("a cancelled loop must not start another pass")
	}
}

func TestWorkerLoopStopsMidPassWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	second := false
	loop := workerLoop{
		interval: time.Hour,
		steps: []workerStep{
			{name: "first", run: func(context.Context) (bool, error) { return false, nil }},
			{name: "second", run: func(context.Context) (bool, error) {
				second = true
				return false, nil
			}},
		},
	}
	loop.steps[0].run = func(context.Context) (bool, error) {
		cancel()
		return false, nil
	}
	if err := loop.run(ctx); err != nil {
		t.Fatalf("run returned %v", err)
	}
	if second {
		t.Fatal("a pass must not start the next step after the context ended")
	}
}

func TestWorkerLoopReturnsStepFailure(t *testing.T) {
	sentinel := errors.New("docker socket closed")
	loop := workerLoop{
		interval: time.Hour,
		steps: []workerStep{
			{name: "init", run: func(context.Context) (bool, error) { return false, nil }},
			{name: "execution", run: func(context.Context) (bool, error) { return false, sentinel }},
			{name: "import", run: func(context.Context) (bool, error) {
				t.Error("steps after a failure must not run")
				return false, nil
			}},
		},
	}
	err := loop.run(context.Background())
	if !errors.Is(err, sentinel) {
		t.Fatalf("run returned %v, want the step error", err)
	}
	if !strings.Contains(err.Error(), "worker step execution") {
		t.Fatalf("error %q does not name the failing step", err)
	}
}

// TestWorkerLoopTreatsCancelDuringStepAsShutdown covers a stop that arrives
// while a runner is mid-call: the runner returns the context error, and the
// worker exits cleanly instead of reporting a failure on shutdown.
func TestWorkerLoopTreatsCancelDuringStepAsShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	loop := workerLoop{
		interval: time.Hour,
		steps: []workerStep{{name: "execution", run: func(ctx context.Context) (bool, error) {
			cancel()
			return false, ctx.Err()
		}}},
	}
	if err := loop.run(ctx); err != nil {
		t.Fatalf("run returned %v, want nil on shutdown", err)
	}
}
