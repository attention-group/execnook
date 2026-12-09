package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

// listBody renders the Engine's container list answer.
func listBody(t *testing.T, rows ...map[string]any) string {
	t.Helper()
	encoded, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("marshal list body: %v", err)
	}
	return string(encoded)
}

// summaryRow is one container as the Engine reports it in a list.
func summaryRow(id, name string, labels map[string]string, state string) map[string]any {
	return map[string]any{
		"Id":     id,
		"Names":  []string{"/" + name},
		"Image":  "execnook/sandbox:latest",
		"Labels": labels,
		"State":  state,
		"Status": state,
	}
}

func TestListManagedAsksForThisNodeContainersOnly(t *testing.T) {
	engine := newFakeEngine(t)
	req := execRequest(t, "task_1", 1)
	engine.on("GET /v1.44/containers/json",
		step{status: http.StatusOK, body: listBody(t, summaryRow("c0ffee", req.Name, profileLabels(req), "running"))})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	rows, err := lifecycle.ListManaged(context.Background(), "node-a")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 || rows[0].ID != "c0ffee" {
		t.Fatalf("list returned %+v", rows)
	}

	calls := engine.calls()
	if len(calls) != 1 {
		t.Fatalf("expected one engine call, got %v", calls)
	}
	uri, err := url.Parse("http://docker" + strings.TrimPrefix(calls[0], "GET "))
	if err != nil {
		t.Fatalf("parse recorded uri: %v", err)
	}
	if uri.Path != "/v1.44/containers/json" {
		t.Errorf("path = %q", uri.Path)
	}
	if got := uri.Query().Get("all"); got != "1" {
		t.Errorf("all = %q, want 1 so stopped containers are included", got)
	}
	var filter map[string][]string
	if err := json.Unmarshal([]byte(uri.Query().Get("filters")), &filter); err != nil {
		t.Fatalf("filters are not JSON: %v", err)
	}
	want := []string{LabelManagedBy + "=" + managedByValue, LabelNode + "=node-a"}
	if strings.Join(filter["label"], ",") != strings.Join(want, ",") {
		t.Errorf("label filters = %v, want %v", filter["label"], want)
	}
}

func TestListManagedDecodesStateAndName(t *testing.T) {
	engine := newFakeEngine(t)
	req := execRequest(t, "task_1", 1)
	engine.on("GET /v1.44/containers/json",
		step{status: http.StatusOK, body: listBody(t,
			summaryRow("c0ffee", req.Name, profileLabels(req), "running"),
			summaryRow("beef", "exn-task-2-exec-1", profileLabels(execRequest(t, "task_2", 1)), "exited"),
		)})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	rows, err := lifecycle.ListManaged(context.Background(), "node-a")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("got %d rows", len(rows))
	}
	if rows[0].Name() != req.Name {
		t.Errorf("name = %q, want %q without the leading slash", rows[0].Name(), req.Name)
	}
	if !rows[0].Running() || rows[1].Running() {
		t.Errorf("running states = %v/%v", rows[0].Running(), rows[1].Running())
	}
	name, taskID, kind, attempt, nodeID, err := rows[1].AttemptRef()
	if err != nil {
		t.Fatalf("attempt ref: %v", err)
	}
	if name != "exn-task_2-exec-1" || taskID != "task_2" || kind != KindExec || attempt != 1 || nodeID != "node-a" {
		t.Errorf("attempt ref = %q %q %q %d %q", name, taskID, kind, attempt, nodeID)
	}
}

func TestListManagedReportsEngineFailure(t *testing.T) {
	engine := newFakeEngine(t)
	engine.on("GET /v1.44/containers/json", step{status: http.StatusUnauthorized, body: `{"message":"permission denied"}`})
	lifecycle := testLifecycle(t, stubEngine(t, engine.ServeHTTP))

	if _, err := lifecycle.ListManaged(context.Background(), "node-a"); err == nil {
		t.Fatal("a refused list must be reported, not treated as an empty node")
	} else if !strings.Contains(err.Error(), "permission denied") {
		t.Errorf("error lost the engine message: %v", err)
	}
}

func TestAttemptRefRejectsUntrustworthyLabels(t *testing.T) {
	valid := map[string]string{
		LabelManagedBy: managedByValue,
		LabelKind:      string(KindExec),
		LabelTask:      "task_1",
		LabelAttempt:   "1",
		LabelNode:      "node-a",
	}
	cases := []struct {
		name   string
		mutate func(map[string]string)
	}{
		{"unmanaged", func(m map[string]string) { delete(m, LabelManagedBy) }},
		{"wrong manager", func(m map[string]string) { m[LabelManagedBy] = "someone-else" }},
		{"no task", func(m map[string]string) { delete(m, LabelTask) }},
		{"bad attempt", func(m map[string]string) { m[LabelAttempt] = "one" }},
		{"zero attempt", func(m map[string]string) { m[LabelAttempt] = "0" }},
		{"bad kind", func(m map[string]string) { m[LabelKind] = "shell" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			labels := make(map[string]string, len(valid))
			for key, value := range valid {
				labels[key] = value
			}
			tc.mutate(labels)
			row := ContainerSummary{ID: "c0ffee", Labels: labels}
			if _, _, _, _, _, err := row.AttemptRef(); err == nil {
				t.Fatal("untrustworthy labels must not identify an attempt")
			}
		})
	}
}

func TestAttemptRefIgnoresNilLabels(t *testing.T) {
	row := ContainerSummary{ID: "c0ffee"}
	if row.ManagedByExecnook() {
		t.Fatal("a container without labels is not managed")
	}
	if _, _, _, _, _, err := row.AttemptRef(); err == nil {
		t.Fatal("a container without labels must not identify an attempt")
	}
}
