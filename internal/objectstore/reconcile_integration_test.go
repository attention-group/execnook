package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

// The reconcile integration test runs against a real S3-compatible service and
// is skipped unless EXECNOOK_S3_ENDPOINT is set, using the same environment as
// TestIntegrationAgainstAS3Service. It exercises the cross-system failures a
// fake service cannot prove: multipart uploads the service really holds, abort
// and delete semantics, and a confirmable object read back over the wire.
//
//	EXECNOOK_S3_ENDPOINT=http://127.0.0.1:9002 \
//	EXECNOOK_S3_BUCKET=execnook-integration \
//	EXECNOOK_S3_ACCESS_KEY=... EXECNOOK_S3_SECRET_KEY=... \
//	go test -count=1 -run TestIntegrationReconcile ./internal/objectstore/ -v
func TestIntegrationReconcileObjectWrites(t *testing.T) {
	endpoint := os.Getenv("EXECNOOK_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("EXECNOOK_S3_ENDPOINT is not set: no real object store to test against")
	}
	bucket := os.Getenv("EXECNOOK_S3_BUCKET")
	if bucket == "" {
		bucket = "execnook-integration"
	}
	client, err := New(Config{
		Endpoint:  endpoint,
		Region:    envOr("EXECNOOK_S3_REGION", "us-east-1"),
		Bucket:    bucket,
		AccessKey: os.Getenv("EXECNOOK_S3_ACCESS_KEY"),
		SecretKey: os.Getenv("EXECNOOK_S3_SECRET_KEY"),
		PathStyle: true,
		Attempts:  3,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if err := client.createBucketForTest(ctx); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	t.Cleanup(func() {
		_ = client.deleteBucketForTest(context.Background())
	})

	store := newTestWriteStore(t)
	base := time.Now().UTC()
	now := base
	referenced := map[string]bool{}
	unknownRefs := false
	refs := ReferenceCheckerFunc(func(_ context.Context, key string) (bool, error) {
		if unknownRefs {
			return false, fmt.Errorf("%w: control-plane database is recovering", ErrReferenceUnknown)
		}
		return referenced[key], nil
	})
	reconciler, err := NewReconciler(client, store, refs, ReconcilerOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}

	// 1. A multipart commit whose database acknowledgement never landed: the
	//    object is on the real service, the record is still pending and already
	//    past its deadline. Reconcile must confirm it from the bytes, not
	//    reclaim it.
	confirmedKey, err := client.Key(NamespaceStaging, "it-reconcile-confirm.bin")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	confirmedContent := deterministicContent(int(MinPartSize) + 77)
	upload, err := client.Upload(ctx, confirmedKey, bytes.NewReader(confirmedContent), UploadOptions{MaxBytes: 64 << 20})
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if !upload.Multipart {
		t.Fatal("expected a multipart commit")
	}
	if _, err := store.Create(WriteRecord{
		ID:         "it-confirm",
		Namespace:  NamespaceStaging,
		Key:        confirmedKey,
		Size:       upload.Size,
		SHA256:     upload.SHA256,
		Deadline:   base.Add(-time.Minute),
		RecordedAt: base.Add(-time.Hour),
	}); err != nil {
		t.Fatalf("Create it-confirm: %v", err)
	}
	confirmed, err := reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover confirm: %v", err)
	}
	if confirmed.Confirmed() != 1 || confirmed.Failed() != 0 || !confirmed.Complete() {
		t.Fatalf("confirm result = %+v, want one confirmation", confirmed)
	}
	rec, err := store.Load("it-confirm")
	if err != nil || rec.State != WriteConfirmed {
		t.Fatalf("it-confirm = %+v, %v; want confirmed", rec, err)
	}
	var readBack bytes.Buffer
	if _, err := client.Download(ctx, confirmedKey, &readBack, DownloadOptions{ExpectedSHA256: upload.SHA256}); err != nil {
		t.Fatalf("Download confirmed object: %v", err)
	}
	if !bytes.Equal(readBack.Bytes(), confirmedContent) {
		t.Fatal("confirmed object bytes differ from what was uploaded")
	}
	if _, err := client.Delete(ctx, confirmedKey); err != nil {
		t.Fatalf("cleanup confirmed object: %v", err)
	}

	// 2. A write interrupted mid-transfer leaves a real incomplete multipart
	//    upload. Inside the window reconcile only reports retry and leaves the
	//    upload alone.
	pendingKey, err := client.Key(NamespaceStaging, "it-reconcile-pending.bin")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	if _, err := store.Create(WriteRecord{
		ID:         "it-pending",
		Namespace:  NamespaceStaging,
		Key:        pendingKey,
		Size:       -1,
		Deadline:   base.Add(30 * time.Minute),
		RecordedAt: base.Add(-time.Hour),
	}); err != nil {
		t.Fatalf("Create it-pending: %v", err)
	}
	leftoverID, err := client.createMultipart(ctx, pendingKey, "", nil)
	if err != nil {
		t.Fatalf("createMultipart: %v", err)
	}
	if _, err := client.uploadPart(ctx, pendingKey, leftoverID, 1, deterministicContent(int(MinPartSize))); err != nil {
		t.Fatalf("uploadPart: %v", err)
	}
	retryPass, err := reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover inside window: %v", err)
	}
	out := retryPass.Outcomes[0]
	if out.Decision.Action != ActionRetry || len(out.Decision.Incomplete) != 1 {
		t.Fatalf("inside window outcome = %+v, want retry reporting the real leftover upload", out)
	}
	if out.Decision.Incomplete[0].UploadID != leftoverID {
		t.Fatalf("reported upload id = %q, want the real one %q", out.Decision.Incomplete[0].UploadID, leftoverID)
	}
	held, err := client.ListIncompleteUploads(ctx, pendingKey)
	if err != nil {
		t.Fatalf("ListIncompleteUploads: %v", err)
	}
	if len(held) != 1 {
		t.Fatalf("real service holds %d uploads after a retry decision, want 1 untouched", len(held))
	}

	// 3. Once the window passes, an unknown reference answer pauses reclaim:
	//    the real upload must survive.
	now = base.Add(31 * time.Minute)
	unknownRefs = true
	pausedPass, err := reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover paused: %v", err)
	}
	if pausedPass.Outcomes[0].Decision.Action != ActionPaused {
		t.Fatalf("paused outcome = %+v, want paused while references are unknown", pausedPass.Outcomes[0])
	}
	held, err = client.ListIncompleteUploads(ctx, pendingKey)
	if err != nil {
		t.Fatalf("ListIncompleteUploads after pause: %v", err)
	}
	if len(held) != 1 {
		t.Fatalf("real service holds %d uploads after a paused reclaim, want 1 untouched", len(held))
	}

	// 4. With the database answering again, the same pass aborts the real
	//    incomplete upload and settles the record.
	unknownRefs = false
	reclaimedPass, err := reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover reclaim: %v", err)
	}
	out = reclaimedPass.Outcomes[0]
	if out.Decision.Action != ActionReclaim || !out.Reclaimed || out.AbortedUploads != 1 || out.Err != nil {
		t.Fatalf("reclaim outcome = %+v, want the real upload aborted and the record reclaimed", out)
	}
	held, err = client.ListIncompleteUploads(ctx, pendingKey)
	if err != nil {
		t.Fatalf("ListIncompleteUploads after reclaim: %v", err)
	}
	if len(held) != 0 {
		t.Fatalf("real service still holds %d uploads after reclaim: %+v", len(held), held)
	}

	// 5. An expired write whose committed object does not match the recorded
	//    digest is reclaimed: the real object is deleted and Stat then reports
	//    not-found.
	orphanKey, err := client.Key(NamespaceStaging, "it-reconcile-expired.bin")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	orphanContent := deterministicContent(4096)
	if _, err := client.Upload(ctx, orphanKey, bytes.NewReader(orphanContent), UploadOptions{MaxBytes: 1 << 20}); err != nil {
		t.Fatalf("Upload orphan: %v", err)
	}
	if _, err := store.Create(WriteRecord{
		ID:         "it-expired",
		Namespace:  NamespaceStaging,
		Key:        orphanKey,
		Size:       int64(len(orphanContent)),
		SHA256:     sha256Hex([]byte("a digest the committed bytes do not have")),
		Deadline:   base.Add(-time.Minute),
		RecordedAt: base.Add(-time.Hour),
	}); err != nil {
		t.Fatalf("Create it-expired: %v", err)
	}
	finalPass, err := reconciler.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover expired: %v", err)
	}
	out = finalPass.Outcomes[0]
	if out.Decision.Action != ActionReclaim || !out.Reclaimed || !out.DeletedObject || out.Err != nil {
		t.Fatalf("expired outcome = %+v, want the real object deleted and the record reclaimed", out)
	}
	if _, err := client.Stat(ctx, orphanKey); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("Stat after reclaim = %v, want ErrObjectNotFound", err)
	}

	// Everything is settled: another pass has nothing to do.
	settled, err := reconciler.Inspect(ctx)
	if err != nil {
		t.Fatalf("final Inspect: %v", err)
	}
	if len(settled.Decisions) != 0 {
		t.Fatalf("final plan = %+v, want no pending decisions", settled.Decisions)
	}
}
