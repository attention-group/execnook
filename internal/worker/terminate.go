package worker

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// Terminating the containers of a sandbox is the first step of cleanup
// (design §7, §12.9): the sandbox has been closed to new work by the control
// plane, and the node has to stop and confirm the exit of every container that
// still belongs to it before the workspace may be removed and its quota
// released. Removing a directory under a container that can still write, or
// freeing a project's limits while its files exist, would each break an
// invariant the workspace package keeps, so those later steps are never even
// reached while a container is left behind.
//
// Which container belongs to which sandbox is local knowledge. The engine
// records only the attempt's labels (task, kind, attempt, node), not the
// sandbox; the node's own deadline record for every attempt it started is what
// links an attempt to the host workspace it was given. A container is treated
// as belonging to a sandbox when its trusted deadline record names that
// sandbox's workspace, or when its task label is the sandbox id itself. No
// other container on the node is ever inspected, stopped or removed.

var (
	// ErrSandboxBusy means a container of the sandbox is locked by another
	// process (the reaper, or a start that is still in flight). Cleanup refuses
	// rather than racing it; the next attempt starts from the same state.
	ErrSandboxBusy = errors.New("worker: a container of the sandbox is locked by another process")
	// ErrContainerStillRunning means a stop request did not end the container:
	// the engine still reports it running, so it is neither removed nor is the
	// workspace touched.
	ErrContainerStillRunning = errors.New("worker: container is still running after stop")
	// ErrUnmanagedContainer means the deterministic container name is occupied
	// by a container without the worker's own labels. It is not ours to remove.
	ErrUnmanagedContainer = errors.New("worker: container at the attempt's name is not managed by execnook")
	// ErrSandboxContainersRemain means a fresh engine listing after teardown
	// still shows a container of the sandbox. The workspace must stay.
	ErrSandboxContainersRemain = errors.New("worker: sandbox containers remain after teardown")
	// ErrInvalidSandboxID means the id cannot safely be used as a directory name
	// or matched against a recorded workspace path.
	ErrInvalidSandboxID = errors.New("worker: invalid sandbox id")
)

// cleanupSandboxIDPattern is the same single-path-component shape the
// workspace package accepts, so a recorded workspace path can be compared with
// the derived one without either side normalising a surprise.
var cleanupSandboxIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)

// defaultStopGrace is how long a container gets to exit on SIGTERM before the
// engine kills it. It matches the grace the node lifecycle tests exercised.
const defaultStopGrace = 5 * time.Second

// CleanupEngine is the part of the Docker adapter that terminating a sandbox
// needs. It deliberately has no Create or Start method: cleanup can end
// containers, never bring one back.
type CleanupEngine interface {
	ListManaged(ctx context.Context, nodeID string) ([]runtime.ContainerSummary, error)
	Inspect(ctx context.Context, ref string) (*runtime.ContainerInfo, error)
	Stop(ctx context.Context, ref string, grace time.Duration) error
	Remove(ctx context.Context, ref string) error
}

// TerminationAction says what happened to one container.
type TerminationAction string

const (
	// TerminationRemovedRunning means the container was running, stopped,
	// re-inspected to confirm it was no longer running, and removed.
	TerminationRemovedRunning TerminationAction = "removed_running"
	// TerminationRemovedExited means the container had already exited and was
	// removed.
	TerminationRemovedExited TerminationAction = "removed_exited"
	// TerminationAbsent means the engine no longer had the container; only a
	// stale local record may have remained and was retired.
	TerminationAbsent TerminationAction = "absent"
)

// ContainerTermination is one container handled by a teardown.
type ContainerTermination struct {
	// Container is the deterministic container name.
	Container string
	// Action is what the teardown did with it.
	Action TerminationAction
	// ExitCode is the exit code observed before removal when the container had
	// exited (zero for a container that was running and stopped, unless the
	// engine reported one on the confirming inspect).
	ExitCode int64
}

// TerminateResult is the outcome of terminating a sandbox's containers.
type TerminateResult struct {
	// SandboxID is the sandbox whose containers were handled.
	SandboxID string
	// Containers lists each container handled, in name order.
	Containers []ContainerTermination
}

// SandboxTerminator ends the containers of one sandbox on this node and
// implements workspace.ContainerProbe for the same sandbox.
//
// It is the node-side counterpart of the workspace Reclaimer: the terminator
// makes "no container of the sandbox exists any more" true by stopping and
// removing them, and the probe lets the reclaimer verify that fact again right
// before it removes the directory.
type SandboxTerminator struct {
	store  *DeadlineStore
	engine CleanupEngine
	nodeID string
	// root is the workspace volume root. A deadline record whose Workspace is
	// <root>/<sandboxID> belongs to that sandbox. An empty root means only
	// containers whose task label is the sandbox id can be attributed.
	root  string
	grace time.Duration
}

// NewSandboxTerminator validates the node configuration. stopGrace zero means
// defaultStopGrace; a negative value is rejected.
func NewSandboxTerminator(store *DeadlineStore, engine CleanupEngine, nodeID, workspaceRoot string, stopGrace time.Duration) (*SandboxTerminator, error) {
	if store == nil {
		return nil, errors.New("worker: a deadline store is required to terminate containers")
	}
	if engine == nil {
		return nil, errors.New("worker: a container lifecycle is required to terminate containers")
	}
	if strings.TrimSpace(nodeID) == "" {
		return nil, errors.New("worker: a node id is required to terminate containers")
	}
	if stopGrace < 0 {
		return nil, fmt.Errorf("worker: stop grace %s must not be negative", stopGrace)
	}
	if stopGrace == 0 {
		stopGrace = defaultStopGrace
	}
	root := strings.TrimSpace(workspaceRoot)
	if root != "" {
		if !filepath.IsAbs(root) {
			return nil, fmt.Errorf("worker: workspace root %q must be absolute", workspaceRoot)
		}
		root = filepath.Clean(root)
	}
	return &SandboxTerminator{store: store, engine: engine, nodeID: nodeID, root: root, grace: stopGrace}, nil
}

// Terminate stops, confirms the exit of and removes every container of the
// sandbox that exists on this node, then checks a fresh listing to prove none
// remains. It is repeatable: a sandbox with no containers left reports success
// with an empty list, and a partly completed teardown continues from whatever
// is still present.
//
// A container that cannot be ended is reported as an error; the remaining
// containers are still processed so one stuck container does not keep the
// others running. The caller must not touch the workspace when Terminate
// returns an error.
func (t *SandboxTerminator) Terminate(ctx context.Context, sandboxID string) (TerminateResult, error) {
	result := TerminateResult{SandboxID: sandboxID}
	if !cleanupSandboxIDPattern.MatchString(sandboxID) {
		return result, fmt.Errorf("%w: %q", ErrInvalidSandboxID, sandboxID)
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	owned, listed, err := t.discover(ctx, sandboxID)
	if err != nil {
		return result, err
	}
	names := attributedNames(owned, listed)
	if len(names) == 0 {
		return result, nil
	}

	var errs []error
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return result, errors.Join(append(errs, err)...)
		}
		entry, err := t.terminateOne(ctx, name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		result.Containers = append(result.Containers, entry)
	}

	if err := ctx.Err(); err != nil {
		// Shutting down: do not claim the sandbox is clear from a listing the
		// cancelled run did not fully perform.
		return result, errors.Join(append(errs, err)...)
	}

	// A fresh listing is the proof that nothing was missed: a container created
	// or renamed while the loop ran, or one removal that silently failed, shows
	// up here instead of being hidden by the earlier snapshot.
	remainingOwned, remainingListed, err := t.discover(ctx, sandboxID)
	if err != nil {
		errs = append(errs, err)
	} else if remaining := attributedNames(remainingOwned, remainingListed); len(remaining) > 0 {
		errs = append(errs, fmt.Errorf("%w: %s", ErrSandboxContainersRemain, strings.Join(remaining, ", ")))
	}
	if len(errs) > 0 {
		return result, errors.Join(errs...)
	}
	return result, nil
}

// Running reports whether any container of the sandbox may still hold the
// workspace. Existence is the test, not just the running state: a stopped
// container still has the workspace bind-mounted in its own namespace, so the
// directory must not be removed while the container exists at all. An engine
// or record read failure is returned as an error, which the workspace reclaimer
// treats as a refusal.
func (t *SandboxTerminator) Running(ctx context.Context, sandboxID string) (bool, error) {
	if !cleanupSandboxIDPattern.MatchString(sandboxID) {
		return false, fmt.Errorf("%w: %q", ErrInvalidSandboxID, sandboxID)
	}
	owned, listed, err := t.discover(ctx, sandboxID)
	if err != nil {
		return false, err
	}
	return len(attributedNames(owned, listed)) > 0, nil
}

// terminateOne handles one container under its per-container lock, in the same
// order the reaper uses: inspect, stop if running, inspect again to confirm the
// end, remove, and only then retire the deadline record.
func (t *SandboxTerminator) terminateOne(ctx context.Context, name string) (ContainerTermination, error) {
	entry := ContainerTermination{Container: name}
	lock, err := t.store.Lock(name)
	if err != nil {
		if errors.Is(err, ErrLocked) {
			return entry, fmt.Errorf("%w: %s", ErrSandboxBusy, name)
		}
		return entry, err
	}
	defer lock.Release()

	info, err := t.engine.Inspect(ctx, name)
	if err != nil {
		if runtime.IsNotFound(err) {
			if rmErr := t.store.Remove(name); rmErr != nil {
				return entry, fmt.Errorf("retire record for absent container %s: %w", name, rmErr)
			}
			entry.Action = TerminationAbsent
			return entry, nil
		}
		return entry, fmt.Errorf("inspect %s: %w", name, err)
	}
	if info == nil || !info.ManagedByExecnook() {
		return entry, fmt.Errorf("%w: %s", ErrUnmanagedContainer, name)
	}

	running := info.State.Running
	if running {
		if err := t.engine.Stop(ctx, name, t.grace); err != nil {
			return entry, fmt.Errorf("stop %s: %w", name, err)
		}
		// A stop answer is a request, not a result; inspecting again is what
		// turns "we asked it to stop" into "it has ended".
		info, err = t.engine.Inspect(ctx, name)
		if err != nil {
			if runtime.IsNotFound(err) {
				if rmErr := t.store.Remove(name); rmErr != nil {
					return entry, fmt.Errorf("retire record for stopped container %s: %w", name, rmErr)
				}
				entry.Action = TerminationRemovedRunning
				return entry, nil
			}
			return entry, fmt.Errorf("confirm stop of %s: %w", name, err)
		}
		if info == nil || info.State.Running {
			return entry, fmt.Errorf("%w: %s", ErrContainerStillRunning, name)
		}
	}
	if info != nil {
		entry.ExitCode = info.State.ExitCode
	}
	if err := t.engine.Remove(ctx, name); err != nil {
		return entry, fmt.Errorf("remove %s: %w", name, err)
	}
	if err := t.store.Remove(name); err != nil {
		return entry, fmt.Errorf("container %s removed but its deadline record could not be retired: %w", name, err)
	}
	if running {
		entry.Action = TerminationRemovedRunning
	} else {
		entry.Action = TerminationRemovedExited
	}
	return entry, nil
}

// discover joins the node's trusted deadline records with the engine's actual
// listing for this node.
//
// owned is the set of record container names attributed to the sandbox.
// listed maps attributed container names to the engine's summary row. Rows
// whose labels do not parse are ignored unless they occupy a name this
// sandbox's own record names, in which case the caller gets an error rather
// than a guess about what that container belongs to.
func (t *SandboxTerminator) discover(ctx context.Context, sandboxID string) (owned map[string]struct{}, listed map[string]runtime.ContainerSummary, err error) {
	records, err := t.store.List()
	if err != nil {
		return nil, nil, fmt.Errorf("worker: cannot read deadline records: %w", err)
	}
	var workspace string
	if t.root != "" {
		workspace = filepath.Clean(filepath.Join(t.root, sandboxID))
	}
	owned = make(map[string]struct{})
	for _, rec := range records {
		if rec.NodeID != t.nodeID {
			continue
		}
		byTask := rec.TaskID == sandboxID
		byWorkspace := workspace != "" && rec.Workspace != "" && filepath.Clean(rec.Workspace) == workspace
		if byTask || byWorkspace {
			owned[rec.Container] = struct{}{}
		}
	}

	rows, err := t.engine.ListManaged(ctx, t.nodeID)
	if err != nil {
		return nil, nil, fmt.Errorf("list managed containers on %s: %w", t.nodeID, err)
	}
	listed = make(map[string]runtime.ContainerSummary)
	for _, row := range rows {
		name, taskID, _, _, rowNode, refErr := row.AttemptRef()
		if refErr != nil {
			if _, ours := owned[row.Name()]; ours {
				return nil, nil, fmt.Errorf("container %q of sandbox %s has untrusted labels: %w", row.Name(), sandboxID, refErr)
			}
			continue
		}
		if rowNode != t.nodeID {
			// The engine filter already restricts by node label; a row that
			// still disagrees is not ours to act on.
			continue
		}
		_, byRecord := owned[name]
		if byRecord || taskID == sandboxID {
			listed[name] = row
		}
	}
	return owned, listed, nil
}

// attributedNames is the sorted union of recorded and listed container names.
func attributedNames(owned map[string]struct{}, listed map[string]runtime.ContainerSummary) []string {
	names := make(map[string]struct{}, len(owned)+len(listed))
	for name := range owned {
		names[name] = struct{}{}
	}
	for name := range listed {
		names[name] = struct{}{}
	}
	if len(names) == 0 {
		return nil
	}
	sorted := make([]string, 0, len(names))
	for name := range names {
		sorted = append(sorted, name)
	}
	sort.Strings(sorted)
	return sorted
}
