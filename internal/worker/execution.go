package worker

import (
	"context"
	"fmt"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// StartExecution starts one execution container for an accepted command.
//
// It is the entry the execution path uses to bring a command to life, and it
// goes through the same two gates as every other attempt on the node:
//
//   - The container request is built by runtime.BuildExecution, so the argv,
//     working directory and environment are validated and everything else is
//     the confirmed Docker + gVisor profile. A request the profile would
//     refuse fails here, before a lock, a record or an engine call exists.
//   - The absolute deadline is persisted by Starter.Start before Docker is
//     asked to create the container, and the per-container lock is held
//     across the record, the create and the start so the reaper cannot race
//     the attempt while it is being born.
//
// The deadline is the earlier of the command's run limit and the sandbox's
// latest expiry as computed by the control plane when it accepted the
// request; the worker never extends it. A zero or past deadline is refused
// with no container started.
//
// The returned info is the created-and-started container. Callers that need
// the exit outcome wait on it separately; the deadline record deliberately
// outlives the process until the termination path removes it.
func (s *Starter) StartExecution(ctx context.Context, spec runtime.ExecutionSpec, deadline time.Time) (*runtime.ContainerInfo, error) {
	return s.startExecution(ctx, spec, deadline, nil)
}

func (s *Starter) startExecution(ctx context.Context, spec runtime.ExecutionSpec, deadline time.Time, beforeStart func(context.Context, string) error) (*runtime.ContainerInfo, error) {
	if spec.NodeID != "" && spec.NodeID != s.nodeID {
		return nil, fmt.Errorf("worker: execution %s names node %q, this node is %q", spec.ExecutionID, spec.NodeID, s.nodeID)
	}
	spec.NodeID = s.nodeID
	container, err := runtime.BuildExecution(spec)
	if err != nil {
		return nil, fmt.Errorf("worker: refusing execution %s: %w", spec.ExecutionID, err)
	}
	return s.Start(ctx, StartRequest{Deadline: deadline, Container: container, BeforeStart: beforeStart})
}
