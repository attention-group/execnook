package worker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// The node test of D12.3 runs OutcomeCollector.Wait against a real Linux node
// with the confirmed Docker + gVisor runtime: the same argv that starts through
// Starter.StartExecution is classified from the engine's own exit facts, so a
// user's non-zero exit and a memory-limit OOM kill reach the control-plane
// outcome shapes as different outcomes, and a container the engine no longer
// knows is reported as result_unknown rather than with a guess.
//
// It runs only when EXECNOOK_NODE_SOCKET and EXECNOOK_NODE_WORKSPACE name the
// node's engine socket and XFS workspace root; otherwise it skips.
func TestNodeOutcomeCollectorClassifiesExitAndOOM(t *testing.T) {
	socket, workspaceRoot, image := nodeExecutionFixture(t)

	ws, err := os.MkdirTemp(workspaceRoot, "node-outcome-worker-")
	if err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(ws) })
	if err := os.Chown(ws, runtime.SandboxUID, runtime.SandboxGID); err != nil {
		t.Fatalf("chown workspace: %v", err)
	}
	if err := os.Chmod(ws, 0o700); err != nil {
		t.Fatalf("chmod workspace: %v", err)
	}

	store, err := NewDeadlineStore(filepath.Join(t.TempDir(), "deadlines"))
	if err != nil {
		t.Fatalf("NewDeadlineStore: %v", err)
	}
	lc := runtime.NewLifecycle(socket, 2*time.Minute)
	starter, err := NewStarter(store, lc, "node.test")
	if err != nil {
		t.Fatalf("NewStarter: %v", err)
	}
	collector, err := NewOutcomeCollector(lc, "node.test")
	if err != nil {
		t.Fatalf("NewOutcomeCollector: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cases := []struct {
		name       string
		execution  string
		argv       []string
		limits     runtime.Limits
		logStatus  string
		wantStatus string
		wantReason string
		wantExit   int
		wantLog    string
	}{
		{
			name:       "user exit is a user exit",
			execution:  "exe.node.outcome.exit5",
			argv:       []string{"/bin/sh", "-c", "echo done > out.txt; exit 5"},
			logStatus:  LogStatusComplete,
			wantStatus: "failed", wantReason: "user_exit", wantExit: 5, wantLog: LogStatusComplete,
		},
		{
			name:       "oom kill is a platform error",
			execution:  "exe.node.outcome.oom",
			argv:       []string{"/bin/sh", "-c", "dd if=/dev/zero of=/dev/null bs=268435456 count=1"},
			limits:     runtime.Limits{MemoryBytes: 64 << 20},
			logStatus:  LogStatusTruncated,
			wantStatus: "failed", wantReason: "platform_error", wantExit: 137, wantLog: LogStatusTruncated,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			name, err := runtime.ContainerName(tc.execution, runtime.KindExec, 1)
			if err != nil {
				t.Fatalf("ContainerName: %v", err)
			}
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				if err := lc.Cleanup(cleanupCtx, name, 5*time.Second); err != nil {
					t.Errorf("cleanup container %s: %v", name, err)
				}
				_ = store.Remove(name)
			})

			spec := runtime.ExecutionSpec{
				ExecutionID: tc.execution,
				Attempt:     1,
				NodeID:      "node.test",
				Image:       image,
				Workspace:   ws,
				Command:     runtime.Command{Argv: tc.argv},
				Limits:      tc.limits,
			}
			deadline := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Second)
			if _, err := starter.StartExecution(ctx, spec, deadline); err != nil {
				t.Fatalf("StartExecution: %v", err)
			}

			outcome, err := collector.Wait(ctx, tc.execution, 1, StopReasonNone, tc.logStatus)
			if err != nil {
				t.Fatalf("Wait: %v", err)
			}
			if outcome.Status != tc.wantStatus || outcome.Reason != tc.wantReason {
				t.Errorf("outcome = %+v, want status=%q reason=%q", outcome, tc.wantStatus, tc.wantReason)
			}
			if outcome.ExitCode == nil || *outcome.ExitCode != tc.wantExit {
				t.Errorf("exit code = %v, want %d", outcome.ExitCode, tc.wantExit)
			}
			if outcome.LogStatus != tc.wantLog {
				t.Errorf("log status = %q, want %q", outcome.LogStatus, tc.wantLog)
			}
		})
	}

	t.Run("missing container is result unknown", func(t *testing.T) {
		outcome, err := collector.Wait(ctx, "exe.node.outcome.missing", 1, StopReasonNone, "")
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if outcome.Status != "interrupted" || outcome.Reason != "result_unknown" || outcome.ExitCode != nil || outcome.LogStatus != LogStatusInterrupted {
			t.Errorf("outcome = %+v, want interrupted/result_unknown with no exit code", outcome)
		}
	})
}
