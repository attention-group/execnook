package objectstore

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestNewStagingReclaimerRequiresDependencies(t *testing.T) {
	_, client := newFakeClient(t)
	refs := ReferenceCheckerFunc(func(context.Context, string) (bool, error) { return true, nil })
	gate := CleanupGateFunc(func(context.Context) error { return nil })
	if _, err := NewStagingReclaimer(nil, refs, gate, StagingReclaimerOptions{}); err == nil {
		t.Fatal("no client succeeded, want an error")
	}
	if _, err := NewStagingReclaimer(client, nil, gate, StagingReclaimerOptions{}); err == nil {
		t.Fatal("no reference source succeeded, want an error")
	}
	if _, err := NewStagingReclaimer(client, refs, nil, StagingReclaimerOptions{}); err == nil {
		t.Fatal("no cleanup gate succeeded, want an error")
	}
	if _, err := NewStagingReclaimer(client, refs, gate, StagingReclaimerOptions{MinAge: -time.Second}); err == nil {
		t.Fatal("negative minimum age succeeded, want an error")
	}
	if _, err := NewStagingReclaimer(client, refs, gate, StagingReclaimerOptions{MaxPages: -1}); err == nil {
		t.Fatal("negative page budget succeeded, want an error")
	}
	if _, err := NewStagingReclaimer(client, refs, gate, StagingReclaimerOptions{}); err != nil {
		t.Fatalf("valid constructor: %v", err)
	}
}

func TestListObjectsPaginatesAndIsolatesNamespace(t *testing.T) {
	fake, client := newFakeClient(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		key, err := client.Key(NamespaceStaging, fmt.Sprintf("obj-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		fake.putObject(key, []byte(fmt.Sprintf("body-%d", i)), nil)
	}
	pub, err := client.Key(NamespacePublished, "obj-pub")
	if err != nil {
		t.Fatal(err)
	}
	fake.putObject(pub, []byte("published"), nil)
	fake.listPageSize = 2

	listing, err := client.ListObjects(ctx, NamespaceStaging, ListOptions{})
	if err != nil {
		t.Fatalf("ListObjects: %v", err)
	}
	if !listing.Complete {
		t.Fatal("listing of 5 keys across 3 pages is incomplete")
	}
	if listing.Pages != 3 || len(listing.Objects) != 5 {
		t.Fatalf("pages=%d objects=%d, want 3 and 5", listing.Pages, len(listing.Objects))
	}
	for i, obj := range listing.Objects {
		want := fmt.Sprintf("staging/obj-%d", i)
		if obj.Key != want {
			t.Fatalf("object %d key = %q, want %q", i, obj.Key, want)
		}
		if obj.Size != int64(len(fmt.Sprintf("body-%d", i))) {
			t.Fatalf("object %q size = %d", obj.Key, obj.Size)
		}
		if !obj.LastModified.Equal(fakeObjectTime) {
			t.Fatalf("object %q modified = %v, want %v", obj.Key, obj.LastModified, fakeObjectTime)
		}
	}
}

func TestListObjectsIncompleteWarnings(t *testing.T) {
	ctx := context.Background()
	t.Run("missing continuation token", func(t *testing.T) {
		fake, client := newFakeClient(t)
		for i := 0; i < 3; i++ {
			key, _ := client.Key(NamespaceStaging, fmt.Sprintf("a-%d", i))
			fake.putObject(key, []byte("x"), nil)
		}
		fake.listPageSize = 2
		fake.listDropToken = true
		listing, err := client.ListObjects(ctx, NamespaceStaging, ListOptions{})
		if err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
		if listing.Complete {
			t.Fatal("listing without a continuation token reported complete")
		}
	})
	t.Run("page budget exhausted", func(t *testing.T) {
		fake, client := newFakeClient(t)
		for i := 0; i < 5; i++ {
			key, _ := client.Key(NamespaceStaging, fmt.Sprintf("b-%d", i))
			fake.putObject(key, []byte("x"), nil)
		}
		fake.listPageSize = 2
		listing, err := client.ListObjects(ctx, NamespaceStaging, ListOptions{MaxPages: 2})
		if err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
		if listing.Complete || listing.Pages != 2 {
			t.Fatalf("complete=%v pages=%d, want incomplete after 2 pages", listing.Complete, listing.Pages)
		}
	})
	t.Run("unknown namespace", func(t *testing.T) {
		_, client := newFakeClient(t)
		if _, err := client.ListObjects(ctx, Namespace("other"), ListOptions{}); err == nil {
			t.Fatal("unknown namespace succeeded, want an error")
		}
	})
}

// stagingFixture builds a reclaimer over a fake service whose staging objects
// the test shapes directly. The sweep clock is two days after the fake
// objects' modification time unless a test overrides it.
type stagingFixture struct {
	t      *testing.T
	fake   *fakeS3
	client *Client
	now    time.Time
	refs   func(context.Context, string) (bool, error)
	gate   func(context.Context) error
	opts   StagingReclaimerOptions
}

func newStagingFixture(t *testing.T) *stagingFixture {
	t.Helper()
	fake, client := newFakeClient(t)
	f := &stagingFixture{
		t:      t,
		fake:   fake,
		client: client,
		now:    fakeObjectTime.Add(48 * time.Hour),
		refs:   func(context.Context, string) (bool, error) { return false, nil },
		gate:   func(context.Context) error { return nil },
	}
	f.opts = StagingReclaimerOptions{
		Now:    func() time.Time { return f.now },
		MinAge: time.Hour,
	}
	return f
}

func (f *stagingFixture) put(ns Namespace, id string, modified time.Time) string {
	f.t.Helper()
	key, err := f.client.Key(ns, id)
	if err != nil {
		f.t.Fatalf("Key: %v", err)
	}
	f.fake.putObject(key, []byte("payload-"+id), nil)
	if !modified.IsZero() {
		f.fake.mu.Lock()
		if obj, ok := f.fake.objects[key]; ok {
			obj.modified = modified
		}
		f.fake.mu.Unlock()
	}
	return key
}

func (f *stagingFixture) reclaim() *StagingReclaimer {
	f.t.Helper()
	r, err := NewStagingReclaimer(f.client, ReferenceCheckerFunc(f.refs), CleanupGateFunc(f.gate), f.opts)
	if err != nil {
		f.t.Fatalf("NewStagingReclaimer: %v", err)
	}
	return r
}

func (f *stagingFixture) exists(key string) bool {
	f.fake.mu.Lock()
	defer f.fake.mu.Unlock()
	_, ok := f.fake.objects[key]
	return ok
}

func TestStagingSweepDeletesOnlyExpiredUnreferencedStaging(t *testing.T) {
	f := newStagingFixture(t)
	orphanA := f.put(NamespaceStaging, "orphan-a", time.Time{})
	orphanB := f.put(NamespaceStaging, "orphan-b", time.Time{})
	live := f.put(NamespaceStaging, "live", time.Time{})
	young := f.put(NamespaceStaging, "young", f.now.Add(-30*time.Minute))
	published := f.put(NamespacePublished, "orphan-published", time.Time{})
	f.put(NamespaceStaging, "undated", time.Time{})
	// Remove the modification time of one staging object: an object whose age
	// cannot be read is never treated as expired.
	undated, _ := f.client.Key(NamespaceStaging, "undated")
	f.fake.mu.Lock()
	f.fake.objects[undated].modified = time.Time{}
	f.fake.mu.Unlock()
	f.refs = func(_ context.Context, key string) (bool, error) { return key == live, nil }

	res, err := f.reclaim().Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v (result %+v)", err, res)
	}
	if res.Paused || res.PauseErr != nil {
		t.Fatalf("Sweep paused: %+v", res)
	}
	if res.Listed != 5 || !res.ListComplete {
		t.Fatalf("listed=%d complete=%v, want 5 and true", res.Listed, res.ListComplete)
	}
	if res.Deleted != 2 || res.Referenced != 1 || res.TooYoung != 2 || res.Ignored != 0 {
		t.Fatalf("result = %+v, want deleted 2, referenced 1, too young 2", res)
	}
	if f.exists(orphanA) || f.exists(orphanB) {
		t.Fatal("expired unreferenced staging objects were not deleted")
	}
	if !f.exists(live) || !f.exists(young) || !f.exists(published) || !f.exists(undated) {
		t.Fatal("sweep deleted an object it must retain")
	}
	// A second pass sees the survivors and deletes nothing more.
	again, err := f.reclaim().Sweep(context.Background())
	if err != nil {
		t.Fatalf("second Sweep: %v", err)
	}
	if again.Deleted != 0 || again.Referenced != 1 || again.TooYoung != 2 || again.Listed != 3 {
		t.Fatalf("second pass = %+v, want no further deletions", again)
	}
}

func TestStagingSweepPausesWhenGateClosed(t *testing.T) {
	f := newStagingFixture(t)
	orphan := f.put(NamespaceStaging, "orphan", time.Time{})
	recovery := errors.New("database is in recovery")
	f.gate = func(context.Context) error { return recovery }

	res, err := f.reclaim().Sweep(context.Background())
	if !errors.Is(err, ErrCleanupPaused) || !errors.Is(err, recovery) {
		t.Fatalf("err = %v, want ErrCleanupPaused joining the gate failure", err)
	}
	if !res.Paused || res.Deleted != 0 || res.Listed != 0 {
		t.Fatalf("result = %+v, want paused with no listing or deletion", res)
	}
	if got := f.fake.callCount("list-objects"); got != 0 {
		t.Fatalf("list-objects called %d times with a closed gate", got)
	}
	if got := f.fake.callCount("delete"); got != 0 {
		t.Fatalf("delete called %d times with a closed gate", got)
	}
	if !f.exists(orphan) {
		t.Fatal("orphan deleted while the cleanup gate was closed")
	}
}

func TestStagingSweepPausesOnIncompleteListing(t *testing.T) {
	t.Run("truncated without token", func(t *testing.T) {
		f := newStagingFixture(t)
		a := f.put(NamespaceStaging, "a", time.Time{})
		b := f.put(NamespaceStaging, "b", time.Time{})
		f.fake.listPageSize = 1
		f.fake.listDropToken = true
		res, err := f.reclaim().Sweep(context.Background())
		if !errors.Is(err, ErrCleanupPaused) || !res.Paused || res.ListComplete {
			t.Fatalf("err=%v result=%+v, want paused on incomplete listing", err, res)
		}
		if res.Deleted != 0 || f.fake.callCount("delete") != 0 {
			t.Fatalf("deleted %d objects from an incomplete listing", res.Deleted)
		}
		if !f.exists(a) || !f.exists(b) {
			t.Fatal("objects removed on an incomplete listing")
		}
	})
	t.Run("page budget exhausted", func(t *testing.T) {
		f := newStagingFixture(t)
		f.put(NamespaceStaging, "a", time.Time{})
		f.put(NamespaceStaging, "b", time.Time{})
		f.fake.listPageSize = 1
		f.opts.MaxPages = 1
		res, err := f.reclaim().Sweep(context.Background())
		if !errors.Is(err, ErrIncompleteListing) || !res.Paused || res.ListComplete {
			t.Fatalf("err=%v result=%+v, want paused on bounded listing", err, res)
		}
		if res.Deleted != 0 {
			t.Fatalf("deleted %d objects when the page budget cut the listing short", res.Deleted)
		}
	})
	t.Run("listing error", func(t *testing.T) {
		f := newStagingFixture(t)
		orphan := f.put(NamespaceStaging, "a", time.Time{})
		f.fake.listFail = 10 // more failures than the client's attempts
		res, err := f.reclaim().Sweep(context.Background())
		if err == nil || !res.Paused || res.Deleted != 0 {
			t.Fatalf("err=%v result=%+v, want a paused pass on listing failure", err, res)
		}
		if !f.exists(orphan) || f.fake.callCount("delete") != 0 {
			t.Fatal("delete attempted after listing failed")
		}
	})
}

func TestStagingSweepPausesOnUnknownReference(t *testing.T) {
	f := newStagingFixture(t)
	first := f.put(NamespaceStaging, "a-orphan", time.Time{})
	second := f.put(NamespaceStaging, "b-unknown", time.Time{})
	third := f.put(NamespaceStaging, "c-orphan", time.Time{})
	unknown := errors.New("database connection refused")
	f.refs = func(_ context.Context, key string) (bool, error) {
		switch key {
		case first:
			return false, nil
		case second:
			return false, unknown
		default:
			return false, nil
		}
	}

	res, err := f.reclaim().Sweep(context.Background())
	if !errors.Is(err, ErrCleanupPaused) || !errors.Is(err, unknown) {
		t.Fatalf("err = %v, want ErrCleanupPaused joining the unknown-reference failure", err)
	}
	if !res.Paused || res.Deleted != 1 {
		t.Fatalf("result = %+v, want paused after the safe deletion that preceded the unknown answer", res)
	}
	if f.exists(first) {
		t.Fatal("orphan before the unknown answer was not deleted")
	}
	if !f.exists(second) || !f.exists(third) {
		t.Fatal("sweep kept deleting after a reference answer became unknown")
	}
	// The answer becomes known (for example, the database has recovered):
	// only the remaining orphans go.
	f.refs = func(context.Context, string) (bool, error) { return false, nil }
	recovered, err := f.reclaim().Sweep(context.Background())
	if err != nil || recovered.Paused || recovered.Deleted != 2 {
		t.Fatalf("recovered sweep: err=%v result=%+v, want 2 deletions", err, recovered)
	}
	if f.exists(second) || f.exists(third) {
		t.Fatal("orphans remained after the reference source recovered")
	}
}

func TestStagingSweepPausesOnDeleteFailure(t *testing.T) {
	f := newStagingFixture(t)
	first := f.put(NamespaceStaging, "a", time.Time{})
	second := f.put(NamespaceStaging, "b", time.Time{})
	for i := 0; i < 3; i++ {
		f.fake.failOnce("delete")
	}
	res, err := f.reclaim().Sweep(context.Background())
	if !errors.Is(err, ErrCleanupPaused) || !res.Paused {
		t.Fatalf("err=%v result=%+v, want a paused pass after delete failure", err, res)
	}
	if len(res.Failures) != 1 || res.Failures[0].Key != first {
		t.Fatalf("failures = %+v, want one failure for %s", res.Failures, first)
	}
	if res.Deleted != 0 || !f.exists(first) || !f.exists(second) {
		t.Fatalf("result=%+v, objects must remain after a failed delete", res)
	}
	// A later pass resumes and finishes.
	res, err = f.reclaim().Sweep(context.Background())
	if err != nil || res.Paused || res.Deleted != 2 {
		t.Fatalf("retry sweep: err=%v result=%+v, want 2 deletions", err, res)
	}
}

func TestStagingSweepCountsAlreadyGoneObject(t *testing.T) {
	f := newStagingFixture(t)
	key := f.put(NamespaceStaging, "vanished", time.Time{})
	f.refs = func(ctx context.Context, _ string) (bool, error) {
		// The object disappears between listing and delete.
		f.fake.mu.Lock()
		delete(f.fake.objects, key)
		f.fake.mu.Unlock()
		return false, nil
	}
	res, err := f.reclaim().Sweep(context.Background())
	if err != nil || res.Paused || res.Deleted != 1 {
		t.Fatalf("err=%v result=%+v, want one idempotent deletion", err, res)
	}
}

func TestStagingSweepHonorsCancelledContext(t *testing.T) {
	f := newStagingFixture(t)
	f.put(NamespaceStaging, "orphan", time.Time{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := f.reclaim().Sweep(ctx)
	if !errors.Is(err, context.Canceled) || !res.Paused || res.Deleted != 0 {
		t.Fatalf("err=%v result=%+v, want paused on cancellation", err, res)
	}
	if f.fake.callCount("list-objects") != 0 || f.fake.callCount("delete") != 0 {
		t.Fatal("service calls made with a cancelled context")
	}
}
