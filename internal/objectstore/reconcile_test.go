package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func snapshotCalls(f *fakeS3) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// reconcileFixture wires a fake service, a real on-disk write store and a
// reference source whose answer the test controls.
type reconcileFixture struct {
	t      *testing.T
	fake   *fakeS3
	client *Client
	store  *WriteStore
	base   time.Time
	now    time.Time
	refs   func(context.Context, string) (bool, error)
}

func newReconcileFixture(t *testing.T) *reconcileFixture {
	t.Helper()
	fake, client := newFakeClient(t)
	base := time.Now().UTC()
	f := &reconcileFixture{
		t:      t,
		fake:   fake,
		client: client,
		store:  newTestWriteStore(t),
		base:   base,
		now:    base,
	}
	f.refs = func(context.Context, string) (bool, error) { return false, nil }
	return f
}

func (f *reconcileFixture) reconciler() *Reconciler {
	f.t.Helper()
	r, err := NewReconciler(f.client, f.store, ReferenceCheckerFunc(f.refs), ReconcilerOptions{
		Now: func() time.Time { return f.now },
	})
	if err != nil {
		f.t.Fatalf("NewReconciler: %v", err)
	}
	return r
}

// createRecord stores a pending write intent under key for id.
func (f *reconcileFixture) createRecord(id string, ns Namespace, key string, size int64, sha string, deadline time.Time) WriteRecord {
	f.t.Helper()
	rec, err := f.store.Create(WriteRecord{
		ID:         id,
		Namespace:  ns,
		Key:        key,
		Size:       size,
		SHA256:     sha,
		Deadline:   deadline,
		RecordedAt: f.base.Add(-2 * time.Hour),
	})
	if err != nil {
		f.t.Fatalf("Create record %s: %v", id, err)
	}
	return rec
}

func TestNewReconcilerRequiresEveryDependency(t *testing.T) {
	_, client := newFakeClient(t)
	store := newTestWriteStore(t)
	refs := ReferenceCheckerFunc(func(context.Context, string) (bool, error) { return false, nil })
	if _, err := NewReconciler(nil, store, refs, ReconcilerOptions{}); err == nil {
		t.Fatal("NewReconciler without a client succeeded, want an error")
	}
	if _, err := NewReconciler(client, nil, refs, ReconcilerOptions{}); err == nil {
		t.Fatal("NewReconciler without a store succeeded, want an error")
	}
	if _, err := NewReconciler(client, store, nil, ReconcilerOptions{}); err == nil {
		t.Fatal("NewReconciler without a reference source succeeded, want an error")
	}
	if _, err := NewReconciler(client, store, refs, ReconcilerOptions{}); err != nil {
		t.Fatalf("NewReconciler with all dependencies: %v", err)
	}
}

func TestReconcileEmptyStoreHasNothingToDo(t *testing.T) {
	f := newReconcileFixture(t)
	r := f.reconciler()
	plan, err := r.Inspect(context.Background())
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if len(plan.Decisions) != 0 || len(plan.Actionable()) != 0 {
		t.Fatalf("plan = %+v, want no decisions", plan)
	}
	result, err := r.Recover(context.Background())
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(result.Outcomes) != 0 || !result.Complete() {
		t.Fatalf("result = %+v, want no outcomes and complete", result)
	}
}

func TestReconcileConfirmsMultipartObjectPastItsDeadline(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, err := f.client.Key(NamespaceStaging, "up-1.bin")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	content := deterministicContent(int(MinPartSize) + 123)
	upload, err := f.client.Upload(ctx, key, bytes.NewReader(content), UploadOptions{MaxBytes: 64 << 20})
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if !upload.Multipart {
		t.Fatal("test needs a multipart object")
	}
	// The record was written before the upload and its window has already
	// passed, as after a crash between the commit and the database write.
	f.createRecord("w-1", NamespaceStaging, key, upload.Size, upload.SHA256, f.base.Add(-time.Minute))
	f.refs = func(context.Context, string) (bool, error) {
		t.Error("the reference source was consulted for an object whose digest matches; a verified object is never reclaimed")
		return false, nil
	}

	r := f.reconciler()
	beforeInspect := len(snapshotCalls(f.fake))
	plan, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	for _, label := range snapshotCalls(f.fake)[beforeInspect:] {
		switch label {
		case "head", "get", "list":
		default:
			t.Fatalf("Inspect issued a mutating %q call, want a read-only inspection", label)
		}
	}
	if len(plan.Decisions) != 1 {
		t.Fatalf("decisions = %d, want 1", len(plan.Decisions))
	}
	dec := plan.Decisions[0]
	if dec.Action != ActionConfirm || !dec.ObjectExists || dec.ObjectSize != upload.Size {
		t.Fatalf("decision = %+v, want confirm of the committed object", dec)
	}
	if len(plan.Actionable()) != 1 || len(plan.Retryable()) != 0 || len(plan.NeedsAttention()) != 0 {
		t.Fatalf("plan buckets actionable=%d retryable=%d attention=%d, want 1/0/0",
			len(plan.Actionable()), len(plan.Retryable()), len(plan.NeedsAttention()))
	}

	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Confirmed() != 1 || result.Reclaimed() != 0 || result.Failed() != 0 || !result.Complete() {
		t.Fatalf("result confirmed=%d reclaimed=%d failed=%d complete=%v, want 1/0/0/true",
			result.Confirmed(), result.Reclaimed(), result.Failed(), result.Complete())
	}
	out := result.Outcomes[0]
	if !out.Done || !out.Confirmed || out.Skipped || out.Err != nil {
		t.Fatalf("outcome = %+v, want a completed confirmation", out)
	}
	stored, err := f.store.Load("w-1")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if stored.State != WriteConfirmed || !stored.SettledAt.Equal(f.base) {
		t.Fatalf("record = %+v, want confirmed settled at %s", stored, f.base)
	}
	if _, err := f.store.Reclaim("w-1", f.base); !errors.Is(err, ErrWriteState) {
		t.Fatalf("Reclaim of confirmed record = %v, want ErrWriteState", err)
	}

	// A second pass has nothing left to decide and touches nothing.
	again, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("second Inspect: %v", err)
	}
	if len(again.Decisions) != 0 {
		t.Fatalf("second Inspect decisions = %+v, want none for a settled record", again.Decisions)
	}
}

func TestReconcileConfirmsObjectWithMetadataDigest(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespacePublished, "artifact-1.csv")
	content := []byte("a,b\n1,2\n")
	f.fake.putObject(key, content, nil)
	f.createRecord("w-1", NamespacePublished, key, int64(len(content)), sha256Hex(content), f.base.Add(time.Hour))

	r := f.reconciler()
	plan, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if len(plan.Decisions) != 1 || plan.Decisions[0].Action != ActionConfirm {
		t.Fatalf("plan = %+v, want confirm", plan.Decisions)
	}
	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Confirmed() != 1 || !result.Complete() {
		t.Fatalf("result = %+v, want one confirmation", result)
	}
}

func TestReconcileRetriesUncommittedWriteInsideWindowAndReportsLeftovers(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-2.bin")
	f.createRecord("w-2", NamespaceStaging, key, -1, "", f.base.Add(time.Hour))
	f.fake.startUpload(key)
	f.fake.startUpload(key)

	r := f.reconciler()
	plan, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if len(plan.Decisions) != 1 {
		t.Fatalf("decisions = %d, want 1", len(plan.Decisions))
	}
	dec := plan.Decisions[0]
	if dec.Action != ActionRetry || dec.ObjectExists || len(dec.Incomplete) != 2 {
		t.Fatalf("decision = %+v, want retry with 2 leftover uploads and no object", dec)
	}
	if len(plan.Retryable()) != 1 || len(plan.Actionable()) != 0 {
		t.Fatalf("plan actionable=%d retryable=%d, want 0/1", len(plan.Actionable()), len(plan.Retryable()))
	}

	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	out := result.Outcomes[0]
	if !out.Skipped || out.Done || out.Confirmed || out.Reclaimed || out.Err != nil {
		t.Fatalf("outcome = %+v, want a skipped retry", out)
	}
	if result.Failed() != 0 || !result.Complete() {
		t.Fatalf("result = %+v, want complete with no failure", result)
	}
	// Retry must not abort uploads that an in-flight retry may own, nor delete
	// anything.
	for _, label := range []string{"abort", "delete", "put", "create"} {
		if n := f.fake.callCount(label); n != 0 {
			t.Fatalf("retry issued %d %q calls, want no mutations", n, label)
		}
	}
	if f.fake.openUploads() != 2 {
		t.Fatalf("open uploads = %d, want 2 untouched", f.fake.openUploads())
	}
	stored, _ := f.store.Load("w-2")
	if stored.State != WritePending {
		t.Fatalf("record state = %s, want pending", stored.State)
	}
}

func TestReconcileRetriesWhenObjectDoesNotMatchTheRecord(t *testing.T) {
	content := []byte("the object on the service")
	otherDigest := sha256Hex([]byte("different bytes entirely"))

	cases := []struct {
		name     string
		size     int64
		sha      string
		wantText string
	}{
		{"digest mismatch", int64(len(content)), otherDigest, "digest"},
		{"size mismatch", int64(len(content)) + 2, sha256Hex(content), "size"},
		{"unmeasured record", -1, "", "no sealed digest"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newReconcileFixture(t)
			ctx := context.Background()
			key, _ := f.client.Key(NamespaceStaging, "up-3.bin")
			f.fake.putObject(key, content, nil)
			f.createRecord("w-3", NamespaceStaging, key, tc.size, tc.sha, f.base.Add(time.Hour))

			r := f.reconciler()
			plan, err := r.Inspect(ctx)
			if err != nil {
				t.Fatalf("Inspect: %v", err)
			}
			dec := plan.Decisions[0]
			if dec.Action != ActionRetry || !dec.ObjectExists {
				t.Fatalf("decision = %+v, want retry with the object present", dec)
			}
			if !strings.Contains(dec.Reason, tc.wantText) {
				t.Fatalf("reason = %q, want it to mention %q", dec.Reason, tc.wantText)
			}
			result, err := r.Recover(ctx)
			if err != nil {
				t.Fatalf("Recover: %v", err)
			}
			if !result.Outcomes[0].Skipped || result.Failed() != 0 {
				t.Fatalf("outcome = %+v, want a skipped retry", result.Outcomes[0])
			}
			if n := f.fake.callCount("delete"); n != 0 {
				t.Fatalf("retry deleted the object (%d deletes), want no mutation inside the window", n)
			}
			if obj, ok := f.fake.object(key); !ok || !bytes.Equal(obj.body, content) {
				t.Fatal("object changed or vanished during a retry decision")
			}
			if stored, _ := f.store.Load("w-3"); stored.State != WritePending {
				t.Fatalf("record state = %s, want pending", stored.State)
			}
		})
	}
}

func TestReconcileReclaimsExpiredUnreferencedWriteInOrder(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-4.bin")
	// The object at the key is not the bytes the record describes, so it
	// cannot be confirmed and the expired write must be reclaimed.
	f.fake.putObject(key, []byte("wrong bytes"), nil)
	f.createRecord("w-4", NamespaceStaging, key, int64(len("expected bytes")), sha256Hex([]byte("expected bytes")), f.base.Add(-time.Minute))
	leftoverA := f.fake.startUpload(key)
	leftoverB := f.fake.startUpload(key)
	// A different key that merely shares the prefix must never be aborted.
	neighbour, _ := f.client.Key(NamespaceStaging, "up-4.bin.extra")
	neighbourUpload := f.fake.startUpload(neighbour)

	r := f.reconciler()
	plan, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	dec := plan.Decisions[0]
	if dec.Action != ActionReclaim || !dec.ObjectExists || len(dec.Incomplete) != 2 {
		t.Fatalf("decision = %+v, want reclaim with exactly the 2 uploads of this key", dec)
	}
	for _, u := range dec.Incomplete {
		if u.Key != key {
			t.Fatalf("incomplete upload for %q listed under key %q", u.Key, key)
		}
	}

	before := len(snapshotCalls(f.fake))
	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Reclaimed() != 1 || result.Failed() != 0 || !result.Complete() {
		t.Fatalf("result = %+v, want one reclaim and no failure", result)
	}
	out := result.Outcomes[0]
	if !out.Done || !out.Reclaimed || out.AbortedUploads != 2 || !out.DeletedObject || out.Err != nil {
		t.Fatalf("outcome = %+v, want 2 aborted uploads, object deleted, record reclaimed", out)
	}
	// Order invariant: abort every leftover upload before deleting the object.
	tail := snapshotCalls(f.fake)[before:]
	lastAbort, firstDelete := -1, -1
	for i, label := range tail {
		if label == "abort" {
			lastAbort = i
		}
		if label == "delete" && firstDelete == -1 {
			firstDelete = i
		}
	}
	if lastAbort < 0 || firstDelete < 0 || lastAbort > firstDelete {
		t.Fatalf("service calls = %v, want every abort before the delete", tail)
	}
	if _, ok := f.fake.object(key); ok {
		t.Fatal("object still exists after reclaim")
	}
	if f.fake.openUploads() != 1 {
		t.Fatalf("open uploads = %d, want only the neighbouring key's upload", f.fake.openUploads())
	}
	if _, ok := f.fake.uploads[leftoverA]; ok {
		t.Fatalf("upload %s survived reclaim", leftoverA)
	}
	if _, ok := f.fake.uploads[leftoverB]; ok {
		t.Fatalf("upload %s survived reclaim", leftoverB)
	}
	if _, ok := f.fake.uploads[neighbourUpload]; !ok {
		t.Fatal("the neighbouring key's upload was aborted, want it untouched")
	}
	stored, err := f.store.Load("w-4")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if stored.State != WriteReclaimed || !stored.SettledAt.Equal(f.base) {
		t.Fatalf("record = %+v, want reclaimed settled at %s", stored, f.base)
	}

	// Idempotent: a second pass has nothing to decide and does not call delete
	// again.
	deletesBefore := f.fake.callCount("delete")
	again, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("second Inspect: %v", err)
	}
	if len(again.Decisions) != 0 {
		t.Fatalf("second plan = %+v, want no pending decisions", again.Decisions)
	}
	if f.fake.callCount("delete") != deletesBefore {
		t.Fatal("a settled record caused another delete")
	}
}

func TestReconcileReclaimsNeverCommittedWrite(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-5.bin")
	f.createRecord("w-5", NamespaceStaging, key, -1, "", f.base.Add(-time.Second))
	f.fake.startUpload(key)

	r := f.reconciler()
	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Reclaimed() != 1 || result.Failed() != 0 {
		t.Fatalf("result = %+v, want one reclaim", result)
	}
	out := result.Outcomes[0]
	if !out.Reclaimed || out.AbortedUploads != 1 || out.DeletedObject {
		t.Fatalf("outcome = %+v, want 1 aborted upload and no object deletion", out)
	}
	if f.fake.openUploads() != 0 {
		t.Fatalf("open uploads = %d, want 0", f.fake.openUploads())
	}
	if stored, _ := f.store.Load("w-5"); stored.State != WriteReclaimed {
		t.Fatalf("record state = %s, want reclaimed", stored.State)
	}
}

func TestReconcilePausesReclaimWhenReferencesAreUnknown(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-6.bin")
	f.createRecord("w-6", NamespaceStaging, key, -1, "", f.base.Add(-time.Minute))
	f.fake.startUpload(key)

	unknown := true
	f.refs = func(context.Context, string) (bool, error) {
		if unknown {
			return false, fmt.Errorf("%w: database is recovering", ErrReferenceUnknown)
		}
		return false, nil
	}

	r := f.reconciler()
	plan, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	dec := plan.Decisions[0]
	if dec.Action != ActionPaused || dec.Err != nil {
		t.Fatalf("decision = %+v, want paused without an inspection error", dec)
	}
	if !strings.Contains(dec.Reason, "paused") {
		t.Fatalf("reason = %q, want it to say reclaim is paused", dec.Reason)
	}
	if len(plan.Actionable()) != 0 {
		t.Fatalf("actionable = %+v, want none while references are unknown", plan.Actionable())
	}
	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Failed() != 0 || result.Reclaimed() != 0 || !result.Outcomes[0].Skipped {
		t.Fatalf("result = %+v, want a paused (skipped, no failure) outcome", result)
	}
	for _, label := range []string{"abort", "delete"} {
		if n := f.fake.callCount(label); n != 0 {
			t.Fatalf("paused reclaim issued %d %q calls, want none", n, label)
		}
	}
	if f.fake.openUploads() != 1 {
		t.Fatal("paused reclaim aborted an upload")
	}
	if stored, _ := f.store.Load("w-6"); stored.State != WritePending {
		t.Fatalf("record state = %s, want pending while paused", stored.State)
	}

	// The database answers again: the next pass finishes the reclaim.
	unknown = false
	after, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover after recovery: %v", err)
	}
	if after.Reclaimed() != 1 || after.Failed() != 0 {
		t.Fatalf("result after recovery = %+v, want one reclaim", after)
	}
	if f.fake.openUploads() != 0 {
		t.Fatalf("open uploads = %d after resumed reclaim, want 0", f.fake.openUploads())
	}
}

func TestReconcileBlocksExpiredWriteThatIsStillReferenced(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-7.bin")
	f.createRecord("w-7", NamespaceStaging, key, -1, "", f.base.Add(-time.Minute))
	f.fake.putObject(key, []byte("live object"), nil)
	f.refs = func(context.Context, string) (bool, error) { return true, nil }

	r := f.reconciler()
	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	dec := result.Outcomes[0].Decision
	if dec.Action != ActionBlocked || !strings.Contains(dec.Reason, "referenced") {
		t.Fatalf("decision = %+v, want blocked mentioning the live reference", dec)
	}
	if !result.Outcomes[0].Skipped || result.Failed() != 0 {
		t.Fatalf("outcome = %+v, want skipped without error", result.Outcomes[0])
	}
	if n := f.fake.callCount("delete"); n != 0 {
		t.Fatalf("referenced key deleted (%d deletes)", n)
	}
	if _, ok := f.fake.object(key); !ok {
		t.Fatal("referenced object vanished")
	}
	if stored, _ := f.store.Load("w-7"); stored.State != WritePending {
		t.Fatalf("record state = %s, want pending", stored.State)
	}
}

func TestReconcileRechecksReferencesBeforeMutation(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-8.bin")
	f.createRecord("w-8", NamespaceStaging, key, -1, "", f.base.Add(-time.Minute))

	calls := 0
	f.refs = func(context.Context, string) (bool, error) {
		calls++
		if calls == 1 {
			return false, nil // Inspect: unreferenced
		}
		return true, nil // by the time Recover mutates, a live row exists
	}

	r := f.reconciler()
	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	out := result.Outcomes[0]
	if out.Decision.Action != ActionReclaim {
		t.Fatalf("planned action = %s, want reclaim", out.Decision.Action)
	}
	if !out.Skipped || out.Reclaimed || out.Err != nil {
		t.Fatalf("outcome = %+v, want a skipped reclaim after the reference re-check", out)
	}
	if calls < 2 {
		t.Fatalf("reference source called %d times, want a second check before mutation", calls)
	}
	if n := f.fake.callCount("delete"); n != 0 {
		t.Fatalf("delete issued %d times after a live reference appeared", n)
	}
	if stored, _ := f.store.Load("w-8"); stored.State != WritePending {
		t.Fatalf("record state = %s, want pending", stored.State)
	}
}

func TestReconcileAbortFailureKeepsRecordAndResumes(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-9.bin")
	f.createRecord("w-9", NamespaceStaging, key, -1, "", f.base.Add(-time.Minute))
	f.fake.startUpload(key)
	// Exhaust every retry of the abort request.
	for i := 0; i < 3; i++ {
		f.fake.failOnce("abort")
	}

	r := f.reconciler()
	first, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	out := first.Outcomes[0]
	if out.Err == nil || !errors.Is(out.Err, ErrAbortFailed) {
		t.Fatalf("outcome error = %v, want ErrAbortFailed", out.Err)
	}
	if out.Reclaimed || out.Done {
		t.Fatalf("outcome = %+v, want an unsuccessful reclaim", out)
	}
	if first.Failed() != 1 || first.Complete() {
		t.Fatalf("result = %+v, want one failure", first)
	}
	if n := f.fake.callCount("delete"); n != 0 {
		t.Fatalf("delete issued %d times after abort failed, want 0", n)
	}
	if f.fake.openUploads() != 1 {
		t.Fatalf("open uploads = %d, want the failed upload retained for the retry", f.fake.openUploads())
	}
	if stored, _ := f.store.Load("w-9"); stored.State != WritePending {
		t.Fatalf("record state = %s, want pending after a failed abort", stored.State)
	}

	second, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("second Recover: %v", err)
	}
	if second.Reclaimed() != 1 || second.Failed() != 0 || second.Outcomes[0].AbortedUploads != 1 {
		t.Fatalf("second result = %+v, want the abort to be retried and completed", second)
	}
	if f.fake.openUploads() != 0 {
		t.Fatalf("open uploads = %d after resumed reclaim, want 0", f.fake.openUploads())
	}
	if stored, _ := f.store.Load("w-9"); stored.State != WriteReclaimed {
		t.Fatalf("record state = %s, want reclaimed", stored.State)
	}
}

func TestReconcileDeleteFailureKeepsRecordAndResumes(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-10.bin")
	f.fake.putObject(key, []byte("expired object"), nil)
	f.createRecord("w-10", NamespaceStaging, key, -1, "", f.base.Add(-time.Minute))
	for i := 0; i < 3; i++ {
		f.fake.failOnce("delete")
	}

	r := f.reconciler()
	first, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	out := first.Outcomes[0]
	if out.Err == nil || out.Reclaimed || out.DeletedObject {
		t.Fatalf("outcome = %+v, want a failed delete that keeps the record", out)
	}
	if stored, _ := f.store.Load("w-10"); stored.State != WritePending {
		t.Fatalf("record state = %s, want pending after a failed delete", stored.State)
	}
	if _, ok := f.fake.object(key); !ok {
		t.Fatal("object disappeared despite the delete failing")
	}

	second, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("second Recover: %v", err)
	}
	if second.Reclaimed() != 1 || second.Failed() != 0 || !second.Outcomes[0].DeletedObject {
		t.Fatalf("second result = %+v, want the delete retried and completed", second)
	}
	if _, ok := f.fake.object(key); ok {
		t.Fatal("object still present after resumed reclaim")
	}
	if stored, _ := f.store.Load("w-10"); stored.State != WriteReclaimed {
		t.Fatalf("record state = %s, want reclaimed", stored.State)
	}
}

func TestReconcileBlocksKeyOutsideClientNamespacePrefix(t *testing.T) {
	fake, server := newFakeS3(t, "exn-test")
	client := mustClient(t, Config{
		Endpoint:  server.URL,
		Prefix:    "env1",
		PathStyle: true,
		Attempts:  2,
	})
	client.sleep = func(context.Context, time.Duration) error { return nil }
	store := newTestWriteStore(t)
	base := time.Now().UTC()
	// The store accepts "staging/..." because a namespace segment is present,
	// but this client writes under "env1/"; the reconciler must refuse to point
	// a service call at a key outside its configured prefix and namespace.
	if _, err := store.Create(WriteRecord{
		ID:         "w-11",
		Namespace:  NamespaceStaging,
		Key:        "staging/up-11.bin",
		Size:       -1,
		Deadline:   base.Add(time.Hour),
		RecordedAt: base,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	r, err := NewReconciler(client, store, ReferenceCheckerFunc(func(context.Context, string) (bool, error) {
		t.Error("reference source consulted for a key outside the client prefix")
		return false, nil
	}), ReconcilerOptions{Now: func() time.Time { return base }})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	result, err := r.Recover(context.Background())
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	dec := result.Outcomes[0].Decision
	if dec.Action != ActionBlocked || !errors.Is(dec.Err, ErrInvalidWrite) {
		t.Fatalf("decision = %+v, want blocked with ErrInvalidWrite", dec)
	}
	if !result.Outcomes[0].Skipped || result.Failed() != 1 {
		t.Fatalf("outcome = %+v, want skipped failure", result.Outcomes[0])
	}
	for _, label := range []string{"head", "list", "delete", "abort", "put"} {
		if n := fake.callCount(label); n != 0 {
			t.Fatalf("refused record issued %d %q calls, want 0", n, label)
		}
	}
	if stored, _ := store.Load("w-11"); stored.State != WritePending {
		t.Fatalf("record state = %s, want pending", stored.State)
	}
}

func TestReconcileInspectionFailureBlocksOneRecordAndContinuesOthers(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	keyA, _ := f.client.Key(NamespaceStaging, "a.bin")
	keyB, _ := f.client.Key(NamespaceStaging, "b.bin")
	contentA := []byte("alpha")
	contentB := []byte("beta")
	f.fake.putObject(keyA, contentA, nil)
	f.fake.putObject(keyB, contentB, nil)
	f.createRecord("a-1", NamespaceStaging, keyA, int64(len(contentA)), sha256Hex(contentA), f.base.Add(time.Hour))
	f.createRecord("b-1", NamespaceStaging, keyB, int64(len(contentB)), sha256Hex(contentB), f.base.Add(time.Hour))
	// The first record's HEAD exhausts every retry; the second record's HEAD is
	// the next request and succeeds.
	for i := 0; i < 3; i++ {
		f.fake.failOnce("head")
	}

	r := f.reconciler()
	plan, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if len(plan.Decisions) != 2 {
		t.Fatalf("decisions = %d, want 2", len(plan.Decisions))
	}
	if plan.Decisions[0].Action != ActionBlocked || plan.Decisions[0].Err == nil {
		t.Fatalf("first decision = %+v, want blocked with the stat error", plan.Decisions[0])
	}
	if plan.Decisions[1].Action != ActionConfirm {
		t.Fatalf("second decision = %+v, want confirm", plan.Decisions[1])
	}
	if got := len(plan.NeedsAttention()); got != 1 {
		t.Fatalf("NeedsAttention = %d, want 1", got)
	}
	// Recover inspects again; exhaust the first record's HEAD for that pass too
	// so the second record still has to be confirmed while the first stays open.
	for i := 0; i < 3; i++ {
		f.fake.failOnce("head")
	}

	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Failed() != 1 || result.Confirmed() != 1 || result.Complete() {
		t.Fatalf("result confirmed=%d failed=%d complete=%v, want 1/1/false",
			result.Confirmed(), result.Failed(), result.Complete())
	}
	if result.Outcomes[0].Err == nil {
		t.Fatalf("first outcome = %+v, want the inspection error reported", result.Outcomes[0])
	}
	if !result.Outcomes[1].Done || !result.Outcomes[1].Confirmed {
		t.Fatalf("second outcome = %+v, want a completed confirmation", result.Outcomes[1])
	}
	if stored, _ := f.store.Load("a-1"); stored.State != WritePending {
		t.Fatalf("record a-1 state = %s, want pending", stored.State)
	}
	if stored, _ := f.store.Load("b-1"); stored.State != WriteConfirmed {
		t.Fatalf("record b-1 state = %s, want confirmed", stored.State)
	}
}

func TestReconcileBlocksWhenIncompleteUploadsCannotBeListed(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-12.bin")
	f.createRecord("w-12", NamespaceStaging, key, -1, "", f.base.Add(-time.Minute))
	for i := 0; i < 3; i++ {
		f.fake.failOnce("list")
	}

	r := f.reconciler()
	result, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	out := result.Outcomes[0]
	if out.Decision.Action != ActionBlocked || out.Err == nil {
		t.Fatalf("outcome = %+v, want blocked with the list error", out)
	}
	if n := f.fake.callCount("delete"); n != 0 {
		t.Fatalf("delete issued %d times without a readable upload list", n)
	}
	if stored, _ := f.store.Load("w-12"); stored.State != WritePending {
		t.Fatalf("record state = %s, want pending", stored.State)
	}
}

func TestReconcileConfirmRefusesWhenObjectDisappearedAfterPlan(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-13.bin")
	content := []byte("verified once")
	f.fake.putObject(key, content, nil)
	f.createRecord("w-13", NamespaceStaging, key, int64(len(content)), sha256Hex(content), f.base.Add(time.Hour))

	r := f.reconciler()
	plan, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	dec := plan.Decisions[0]
	if dec.Action != ActionConfirm {
		t.Fatalf("decision action = %s, want confirm", dec.Action)
	}
	// Someone removes the object between the plan and the confirmation.
	f.fake.mu.Lock()
	delete(f.fake.objects, key)
	f.fake.mu.Unlock()

	out := r.confirm(ctx, dec)
	if out.Err == nil || out.Done || out.Confirmed {
		t.Fatalf("outcome = %+v, want a failed confirmation", out)
	}
	if stored, _ := f.store.Load("w-13"); stored.State != WritePending {
		t.Fatalf("record state = %s, want pending when the object vanished", stored.State)
	}
}

func TestReconcileReclaimSkipsRecordSettledAfterPlan(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-14.bin")
	f.createRecord("w-14", NamespaceStaging, key, -1, "", f.base.Add(-time.Minute))

	r := f.reconciler()
	plan, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	dec := plan.Decisions[0]
	if dec.Action != ActionReclaim {
		t.Fatalf("decision action = %s, want reclaim", dec.Action)
	}
	// Another actor confirms the record after the plan was taken.
	if _, err := f.store.Confirm("w-14", f.base); err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	out := r.reclaim(ctx, dec)
	if !out.Skipped || out.Reclaimed || out.Done || out.Err != nil {
		t.Fatalf("outcome = %+v, want the reclaim skipped for a settled record", out)
	}
	if !strings.Contains(out.Detail, "confirmed") {
		t.Fatalf("detail = %q, want it to mention the confirmed state", out.Detail)
	}
	if stored, _ := f.store.Load("w-14"); stored.State != WriteConfirmed {
		t.Fatalf("record state = %s, want confirmed preserved", stored.State)
	}
}

func TestReconcileReclaimIsIdempotentForAnAlreadyReclaimedRecord(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-15.bin")
	f.createRecord("w-15", NamespaceStaging, key, -1, "", f.base.Add(-time.Minute))
	r := f.reconciler()
	plan, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if _, err := f.store.Reclaim("w-15", f.base); err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	deletesBefore := f.fake.callCount("delete")
	out := r.reclaim(ctx, plan.Decisions[0])
	if !out.Done || !out.Reclaimed || out.Err != nil {
		t.Fatalf("outcome = %+v, want an idempotent completed reclaim", out)
	}
	if !strings.Contains(out.Detail, "already reclaimed") {
		t.Fatalf("detail = %q, want it to say the record was already reclaimed", out.Detail)
	}
	if f.fake.callCount("delete") != deletesBefore {
		t.Fatal("an already reclaimed record caused another delete")
	}
}

func TestReconcileUnmeasuredObjectRetriesThenReclaimsAfterDeadline(t *testing.T) {
	f := newReconcileFixture(t)
	ctx := context.Background()
	key, _ := f.client.Key(NamespaceStaging, "up-16.bin")
	content := []byte("committed without a sealed digest")
	f.fake.putObject(key, content, nil)
	f.createRecord("w-16", NamespaceStaging, key, -1, "", f.base.Add(30*time.Minute))

	r := f.reconciler()
	first, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover inside window: %v", err)
	}
	if first.Outcomes[0].Decision.Action != ActionRetry || first.Reclaimed() != 0 {
		t.Fatalf("inside window = %+v, want retry without mutation", first.Outcomes[0])
	}
	if _, ok := f.fake.object(key); !ok {
		t.Fatal("object removed inside the window")
	}

	// The window passes: an object that cannot be verified against a sealed
	// digest and is unreferenced is reclaimed rather than trusted.
	f.now = f.base.Add(31 * time.Minute)
	second, err := r.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover after deadline: %v", err)
	}
	out := second.Outcomes[0]
	if out.Decision.Action != ActionReclaim || !out.Reclaimed || !out.DeletedObject {
		t.Fatalf("after deadline = %+v, want reclaim deleting the unverifiable object", out)
	}
	if _, ok := f.fake.object(key); ok {
		t.Fatal("object still exists after reclaim")
	}
	if stored, _ := f.store.Load("w-16"); stored.State != WriteReclaimed {
		t.Fatalf("record state = %s, want reclaimed", stored.State)
	}
}

func TestReconcileRecordAccessorsCountOutcomes(t *testing.T) {
	result := ReconcileResult{Outcomes: []Outcome{
		{Confirmed: true, Done: true},
		{Reclaimed: true, Done: true},
		{Skipped: true, Detail: "retry"},
		{Err: errors.New("boom")},
	}}
	if result.Confirmed() != 1 || result.Reclaimed() != 1 || result.Failed() != 1 {
		t.Fatalf("counts = confirmed=%d reclaimed=%d failed=%d, want 1/1/1",
			result.Confirmed(), result.Reclaimed(), result.Failed())
	}
	if result.Complete() {
		t.Fatal("Complete() = true with a failed outcome")
	}
	plan := ReconcilePlan{Decisions: []Decision{
		{Action: ActionConfirm},
		{Action: ActionRetry},
		{Action: ActionReclaim},
		{Action: ActionPaused},
		{Action: ActionBlocked},
	}}
	if len(plan.Actionable()) != 2 || len(plan.Retryable()) != 1 || len(plan.NeedsAttention()) != 1 {
		t.Fatalf("plan buckets = actionable=%d retryable=%d attention=%d, want 2/1/1",
			len(plan.Actionable()), len(plan.Retryable()), len(plan.NeedsAttention()))
	}
}
