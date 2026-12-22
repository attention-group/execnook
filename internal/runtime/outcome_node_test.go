package runtime

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// The node test of D12.3 runs AwaitExit against a real Linux node with the
// confirmed Docker + gVisor runtime and proves that the node can tell the
// user's own exit apart from a platform failure:
//
//   - a plain non-zero user exit comes back with that code and OOMKilled=false;
//   - a user process killing itself with SIGKILL also surfaces as 137, but with
//     OOMKilled=false, which is what separates it from an OOM kill;
//   - a process that exceeds the container memory limit is reported by the
//     engine as OOMKilled=true with exit 137, with timestamps present;
//   - a container that no longer exists is reported as not found, so no exit
//     code is fabricated for it.
//
// It runs only when EXECNOOK_NODE_SOCKET and EXECNOOK_NODE_WORKSPACE name the
// node's engine socket and XFS workspace root; otherwise it skips.
func TestNodeAwaitExitDistinguishesUserExitFromOOM(t *testing.T) {
	f := newNodeFixture(t)
	lc := f.lifecycle()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cases := []struct {
		name        string
		executionID string
		argv        []string
		limits      Limits
		wantExit    int64
		wantOOM     bool
	}{
		{
			name:        "user exit five",
			executionID: fmt.Sprintf("exe_node_exit5_%d", time.Now().UnixNano()),
			argv:        []string{"/bin/sh", "-c", "exit 5"},
			wantExit:    5,
		},
		{
			name:        "user kills itself with SIGKILL",
			executionID: fmt.Sprintf("exe_node_sigkill_%d", time.Now().UnixNano()),
			argv:        []string{"/bin/sh", "-c", "kill -9 $$"},
			wantExit:    137,
		},
		{
			name:        "memory limit exceeded",
			executionID: fmt.Sprintf("exe_node_oom_%d", time.Now().UnixNano()),
			argv:        []string{"/bin/sh", "-c", "dd if=/dev/zero of=/dev/null bs=268435456 count=1"},
			limits:      Limits{MemoryBytes: 64 << 20},
			wantExit:    137,
			wantOOM:     true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ws := newExecutionWorkspace(t, f.workspace, "")
			spec := ExecutionSpec{
				ExecutionID: tc.executionID,
				Attempt:     1,
				NodeID:      "node.test",
				Image:       f.image,
				Workspace:   ws,
				Command:     Command{Argv: tc.argv},
				Limits:      tc.limits,
			}
			req, err := BuildExecution(spec)
			if err != nil {
				t.Fatalf("BuildExecution: %v", err)
			}
			reclaim(t, lc, req.Name)

			if _, err := lc.Create(ctx, req); err != nil {
				t.Fatalf("create: %v", err)
			}
			if err := lc.Start(ctx, req.Name); err != nil {
				t.Fatalf("start: %v", err)
			}
			obs, err := lc.AwaitExit(ctx, req.Name)
			if err != nil {
				t.Fatalf("AwaitExit: %v", err)
			}
			if !obs.Confirmed {
				t.Fatalf("observation is not confirmed: %+v", obs)
			}
			if obs.ExitCode != tc.wantExit {
				t.Errorf("exit code = %d, want %d", obs.ExitCode, tc.wantExit)
			}
			if obs.OOMKilled != tc.wantOOM {
				t.Errorf("OOMKilled = %v, want %v", obs.OOMKilled, tc.wantOOM)
			}
			if obs.StateError != "" {
				t.Errorf("state error = %q, want empty", obs.StateError)
			}
			if obs.Status != "exited" || obs.Running {
				t.Errorf("status=%q running=%v, want an exited, stopped container", obs.Status, obs.Running)
			}
			if obs.StartedAt.IsZero() || obs.FinishedAt.IsZero() || obs.FinishedAt.Before(obs.StartedAt) {
				t.Errorf("timestamps started=%s finished=%s, want ordered engine times", obs.StartedAt, obs.FinishedAt)
			}
			if obs.Name != req.Name {
				t.Errorf("observed name = %q, want %q", obs.Name, req.Name)
			}
		})
	}
}

func TestNodeAwaitExitReportsAGoneContainerAsNotFound(t *testing.T) {
	f := newNodeFixture(t)
	lc := f.lifecycle()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	name, err := ContainerName(fmt.Sprintf("exe_node_gone_%d", time.Now().UnixNano()), KindExec, 1)
	if err != nil {
		t.Fatalf("ContainerName: %v", err)
	}
	if _, err := lc.AwaitExit(ctx, name); !IsNotFound(err) {
		t.Fatalf("AwaitExit error = %v, want not found for a container that never existed", err)
	}
}
