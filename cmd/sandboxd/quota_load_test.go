package main

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/sdk"
)

// Start each wave together and drain every result before changing the fixture.
func quotaWave(t *testing.T, n int, run func(int) error) {
	t.Helper()
	var ready sync.WaitGroup
	ready.Add(n)
	start := make(chan struct{})
	results := make(chan error, n)
	for i := range n {
		go func() {
			ready.Done()
			<-start
			results <- run(i)
		}()
	}
	ready.Wait()
	close(start)
	for range n {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

func TestQuotaLifecycleUnderLoadWithPostgres(t *testing.T) {
	f := newSandboxFixture(t, 2*time.Minute)
	ctx, db, project := f.ctx, f.db, f.project
	db.SetMaxOpenConns(12)
	// Leave capacity for multiple sandboxes so project quota decides admission.
	f.exec("UPDATE worker_nodes SET cpu_millicores=8000,memory_bytes=17179869184,workspace_bytes=17179869184,pids_limit=2048 WHERE id=$1", f.node)
	f.exec("UPDATE project_quota_limits SET maximum=1 WHERE project_id=$1 AND resource='sandboxes'", project)
	server := httptest.NewServer(httpapi.NewSandboxHandler(sandboxDBService{db: db}))
	defer server.Close()
	c, err := sdk.NewClient(server.URL, project, f.token, server.Client())
	if err != nil {
		t.Fatal(err)
	}

	check := func(boxes, queue int) {
		t.Helper()
		rows, err := db.QueryContext(ctx, `SELECT q.resource,q.used,COUNT(r.id),COALESCE(SUM(r.amount),0)
 FROM project_quota_limits q LEFT JOIN usage_reservations r USING(project_id,resource)
 WHERE q.project_id=$1 GROUP BY q.resource,q.used`, project)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		want := map[string]int{"sandboxes": boxes, "queued_operations": queue}
		for rows.Next() {
			var resource string
			var used, entries, amount int
			if err := rows.Scan(&resource, &used, &entries, &amount); err != nil {
				t.Fatal(err)
			}
			expected, ok := want[resource]
			if !ok || used != expected || entries != expected || amount != expected {
				t.Fatalf("%s used=%d reservations=%d amount=%d want %d", resource, used, entries, amount, expected)
			}
			delete(want, resource)
		}
		if rows.Err() != nil || len(want) > 0 {
			t.Fatal(rows.Err(), want)
		}
	}
	finish := func(id string) int64 {
		t.Helper()
		attempt, err := postgres.ClaimOperation(ctx, db, project, id, f.node, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if err := postgres.FinishManagedSandboxOperation(ctx, db, project, id, f.node, attempt, postgres.OperationSucceeded); err != nil {
			t.Fatal(err)
		}
		return attempt
	}
	const clients = 24
	create := sdk.CreateRequest{TemplateVersionID: "v1", TTLSeconds: 300}
	ids := make([]string, clients)
	quotaWave(t, clients, func(i int) error {
		box, err := c.CreateSandbox(ctx, "create-one", create)
		ids[i] = box.ID
		return err
	})
	id := ids[0]
	for _, got := range ids {
		if got == "" || got != id {
			t.Fatalf("create replay: %v", ids)
		}
	}
	check(1, 1)
	// Competing keys must never bypass either the project guard or the
	// allocator's non-blocking worker lock.
	quotaWave(t, clients, func(i int) error {
		_, err := c.CreateSandbox(ctx, fmt.Sprintf("box-%d", i), create)
		var problem *sdk.APIError
		if errors.As(err, &problem) && (problem.StatusCode == http.StatusTooManyRequests || problem.StatusCode == http.StatusServiceUnavailable) {
			return nil
		}
		return fmt.Errorf("over-limit sandbox %d: %v", i, err)
	})
	check(1, 1)
	finish(id + "-init")
	check(1, 0)
	cmd := sdk.ExecutionRequest{Argv: []string{"go", "test"}}
	quotaWave(t, clients, func(i int) error {
		job, err := c.SubmitExecution(ctx, id, "job-one", cmd)
		ids[i] = job.ID
		return err
	})
	first := ids[0]
	for _, got := range ids {
		if got == "" || got != first {
			t.Fatalf("submit replay: %v", ids)
		}
	}
	check(1, 1)
	clear(ids)
	quotaWave(t, clients, func(i int) error {
		job, err := c.SubmitExecution(ctx, id, fmt.Sprintf("job-%d", i), cmd)
		var problem *sdk.APIError
		if errors.As(err, &problem) && problem.StatusCode == http.StatusTooManyRequests {
			return nil
		}
		ids[i] = job.ID
		return err
	})
	jobs := map[string]bool{first: true}
	for _, job := range ids {
		if job == "" {
			continue
		}
		if jobs[job] {
			t.Fatalf("duplicate execution %s", job)
		}
		jobs[job] = true
	}
	if len(jobs) != 4 {
		t.Fatalf("accepted %d distinct jobs, want quota of 4", len(jobs))
	}
	check(1, 4)

	// Force the deadline in PostgreSQL to avoid timing assumptions about the host.
	f.exec("UPDATE execution_requests SET deadline=clock_timestamp()-interval '1 second' WHERE project_id=$1", project)
	quotaWave(t, clients, func(i int) error {
		if i%2 == 0 {
			_, err := postgres.ExpireQueuedExecutions(ctx, db, 4)
			return err
		}
		_, err := c.CancelExecution(ctx, first)
		return err
	})
	// A sweep can skip a sandbox locked by cancellation. Drain the remaining
	// requests after the competing transactions have committed.
	if _, err := postgres.ExpireQueuedExecutions(ctx, db, 4); err != nil {
		t.Fatal(err)
	}
	for job := range jobs {
		view, err := c.GetExecution(ctx, job)
		if err != nil || view.Status != "timed_out" || view.StartedAt != nil {
			t.Fatal(job, view, err)
		}
	}
	check(1, 0)
	replay, err := c.SubmitExecution(ctx, id, "job-one", cmd)
	if err != nil || replay.ID != first {
		t.Fatal(replay, err)
	}
	quotaWave(t, clients, func(i int) error {
		_, err := c.SubmitExecution(ctx, id, "cancel-once", cmd)
		return err
	})
	check(1, 1)
	delayed, err := c.SubmitExecution(ctx, id, "cancel-once", cmd)
	if err != nil {
		t.Fatal(err)
	}
	quotaWave(t, clients, func(i int) error {
		view, err := c.CancelExecution(ctx, delayed.ID)
		if err != nil {
			return err
		}
		if view.Status != "canceled" {
			return fmt.Errorf("cancel got %s", view.Status)
		}
		return nil
	})
	check(1, 0)
	f.exec("UPDATE sandboxes SET idle_expires_at=clock_timestamp()-interval '1 second' WHERE project_id=$1 AND id=$2", project, id)
	quotaWave(t, clients, func(i int) error {
		if i%2 == 0 {
			_, err := postgres.ExpireManagedSandboxes(ctx, db, 1)
			return err
		}
		_, err := c.DeleteSandbox(ctx, id)
		return err
	})
	check(1, 0)
	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM sandbox_operations WHERE project_id=$1 AND kind='cleanup'", project).Scan(&count); err != nil || count != 1 {
		t.Fatal("cleanup jobs", count, err)
	}
	// Logical deletion must not return a slot before physical cleanup is confirmed.
	_, err = c.CreateSandbox(ctx, "replacement", create)
	var problem *sdk.APIError
	if !errors.As(err, &problem) || problem.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("creation before cleanup: %v", err)
	}
	attempt := finish(id + "-cleanup")
	quotaWave(t, clients, func(i int) error {
		err := postgres.FinishManagedSandboxOperation(ctx, db, project, id+"-cleanup", f.node, attempt, postgres.OperationSucceeded)
		if !errors.Is(err, postgres.ErrOperationLeaseConflict) {
			return fmt.Errorf("duplicate cleanup result: %v", err)
		}
		return nil
	})
	check(0, 0)
	replacement, err := c.CreateSandbox(ctx, "replacement", create)
	if err != nil || replacement.ID == id || replacement.ID == "" {
		t.Fatal(replacement, err)
	}
	check(1, 1)
	if _, err := c.DeleteSandbox(ctx, replacement.ID); err != nil {
		t.Fatal(err)
	}
	finish(replacement.ID + "-cleanup")
	check(0, 0)
	f.exec("UPDATE worker_nodes SET accepting=false WHERE id=$1", f.node)
}
