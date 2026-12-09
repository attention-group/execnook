package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// ContainerSummary is one row of the Engine's container list. It is the shape
// reconciliation reads at worker startup: enough to tell which attempt a
// container belongs to, without inspecting every container on the node.
type ContainerSummary struct {
	ID     string            `json:"Id"`
	Names  []string          `json:"Names"`
	Image  string            `json:"Image"`
	Labels map[string]string `json:"Labels"`
	State  string            `json:"State"`
	Status string            `json:"Status"`
}

// Name returns the container's single registered name without the Engine's
// leading slash. An unnamed container returns "".
func (c ContainerSummary) Name() string {
	for _, name := range c.Names {
		return strings.TrimPrefix(name, "/")
	}
	return ""
}

// ManagedByExecnook reports whether the container carries the worker's own
// label. Anything without it belongs to someone else on the node and is never
// reconciled, stopped or removed by this worker.
func (c ContainerSummary) ManagedByExecnook() bool {
	return c.Labels != nil && c.Labels[LabelManagedBy] == managedByValue
}

// AttemptRef is the task attempt the container's trusted labels describe.
//
// It is only meaningful for a managed container whose labels are complete and
// well formed: a container that claims to be managed but carries an
// unparseable attempt is not adopted by guesswork. The returned name is the
// deterministic name of the attempt, so the caller can compare it with the
// container's actual name and with its own records.
func (c ContainerSummary) AttemptRef() (name, taskID string, kind Kind, attempt int, nodeID string, err error) {
	if !c.ManagedByExecnook() {
		return "", "", "", 0, "", &APIError{Op: "list", StatusCode: http.StatusOK, Message: "container is not managed by execnook"}
	}
	taskID = strings.TrimSpace(c.Labels[LabelTask])
	kind = Kind(c.Labels[LabelKind])
	nodeID = strings.TrimSpace(c.Labels[LabelNode])
	if taskID == "" {
		return "", "", "", 0, "", fmt.Errorf("container %s has a managed label but no task label", c.ID)
	}
	attempt, convErr := strconv.Atoi(strings.TrimSpace(c.Labels[LabelAttempt]))
	if convErr != nil {
		return "", "", "", 0, "", fmt.Errorf("container %s has an unparseable attempt label %q", c.ID, c.Labels[LabelAttempt])
	}
	name, nameErr := ContainerName(taskID, kind, attempt)
	if nameErr != nil {
		return "", "", "", 0, "", fmt.Errorf("container %s does not describe a valid attempt: %w", c.ID, nameErr)
	}
	return name, taskID, kind, attempt, nodeID, nil
}

// Running reports whether the Engine currently sees the container as running.
func (c ContainerSummary) Running() bool {
	switch strings.ToLower(c.State) {
	case "running", "paused", "restarting":
		return true
	}
	return false
}

// maxContainerList bounds a list answer. A node runs a bounded number of
// sandboxes; a larger answer is a broken endpoint rather than a real inventory.
const maxContainerList = 10000

// ListManaged returns the containers on this node that carry the worker's
// managed label, optionally narrowed to one node id.
//
// It exists for startup reconciliation: the worker compares the node's actual
// containers with its own trusted records before it accepts work. The filter is
// applied by the Engine, so containers belonging to other tooling on the same
// host are never even read.
func (l *Lifecycle) ListManaged(ctx context.Context, nodeID string) ([]ContainerSummary, error) {
	labels := []string{LabelManagedBy + "=" + managedByValue}
	if trimmed := strings.TrimSpace(nodeID); trimmed != "" {
		labels = append(labels, LabelNode+"="+trimmed)
	}
	filters, err := json.Marshal(map[string][]string{"label": labels})
	if err != nil {
		return nil, fmt.Errorf("list: cannot encode the label filter: %w", err)
	}
	status, body, err := l.call(ctx, engineRequest{
		op:     "list",
		method: http.MethodGet,
		path:   "/containers/json?all=1&filters=" + url.QueryEscape(string(filters)),
	})
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, apiError("list", status, body)
	}
	var rows []ContainerSummary
	if err := json.Unmarshal(body, &rows); err != nil {
		return nil, fmt.Errorf("list: engine answer is not valid JSON: %w", err)
	}
	if len(rows) > maxContainerList {
		return nil, fmt.Errorf("list: engine returned %d containers, more than the node can hold", len(rows))
	}
	return rows, nil
}
