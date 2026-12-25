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

// The staging sweep integration test runs against a real S3-compatible
// service (same environment as TestIntegrationAgainstAS3Service). It proves
// what a fake cannot: the real ListObjectsV2 pagination and the sweep's pause
// rules over objects actually stored by the service.
//
//	EXECNOOK_S3_ENDPOINT=http://127.0.0.1:9002 \
//	EXECNOOK_S3_BUCKET=execnook-integration \
//	EXECNOOK_S3_ACCESS_KEY=... EXECNOOK_S3_SECRET_KEY=... \
//	go test -count=1 -run TestIntegrationStagingSweep ./internal/objectstore/ -v
func TestIntegrationStagingSweep(t *testing.T) {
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
	t.Cleanup(func() { _ = client.deleteBucketForTest(context.Background()) })

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	put := func(ns Namespace, id string) string {
		t.Helper()
		key, err := client.Key(ns, id+"-"+suffix)
		if err != nil {
			t.Fatalf("Key: %v", err)
		}
		if _, err := client.Upload(ctx, key, bytes.NewReader([]byte("body-"+id)), UploadOptions{MaxBytes: 1024}); err != nil {
			t.Fatalf("Upload %s: %v", key, err)
		}
		return key
	}
	orphanA := put(NamespaceStaging, "it-sweep-orphan-a")
	orphanB := put(NamespaceStaging, "it-sweep-orphan-b")
	live := put(NamespaceStaging, "it-sweep-live")
	published := put(NamespacePublished, "it-sweep-published")
	t.Cleanup(func() {
		for _, key := range []string{orphanA, orphanB, live, published} {
			_, _ = client.Delete(context.Background(), key)
		}
	})

	// The real listing sees every staging key and no published key.
	listed, err := client.ListObjects(ctx, NamespaceStaging, ListOptions{})
	if err != nil {
		t.Fatalf("ListObjects: %v", err)
	}
	if !listed.Complete {
		t.Fatal("real namespace listing reported incomplete")
	}
	seen := map[string]bool{}
	for _, obj := range listed.Objects {
		seen[obj.Key] = true
		if obj.LastModified.IsZero() {
			t.Fatalf("object %s has no modification time from the service", obj.Key)
		}
	}
	for _, key := range []string{orphanA, orphanB, live} {
		if !seen[key] {
			t.Fatalf("listing missed staging key %s", key)
		}
	}
	if seen[published] {
		t.Fatalf("staging listing included published key %s", published)
	}

	base := time.Now().UTC()
	referenced := map[string]bool{live: true}
	unknown := false
	gateErr := error(nil)
	refs := ReferenceCheckerFunc(func(_ context.Context, key string) (bool, error) {
		if unknown {
			return false, fmt.Errorf("%w: control-plane database is recovering", ErrReferenceUnknown)
		}
		return referenced[key], nil
	})
	gate := CleanupGateFunc(func(context.Context) error { return gateErr })
	exists := func(key string) bool {
		_, err := client.Stat(ctx, key)
		return err == nil
	}

	// 1. A freshly written staging object is inside the grace age: even the
	//    unreferenced ones are not touched.
	fresh, err := NewStagingReclaimer(client, refs, gate, StagingReclaimerOptions{
		Now:    func() time.Time { return base },
		MinAge: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewStagingReclaimer fresh: %v", err)
	}
	res, err := fresh.Sweep(ctx)
	if err != nil || res.Paused || res.Deleted != 0 {
		t.Fatalf("fresh sweep: err=%v result=%+v, want no deletions", err, res)
	}
	if res.TooYoung < 3 {
		t.Fatalf("fresh sweep skipped %d young objects, want at least the 3 staging keys", res.TooYoung)
	}
	if !exists(orphanA) || !exists(orphanB) || !exists(live) {
		t.Fatal("fresh sweep deleted a staging object inside the grace age")
	}

	// 2. Database still recovering (cleanup gate closed): paused, nothing deleted.
	gateErr = errors.New("database is in recovery")
	if res, err := fresh.Sweep(ctx); !errors.Is(err, ErrCleanupPaused) || !res.Paused || res.Deleted != 0 {
		t.Fatalf("gate-closed sweep: err=%v result=%+v, want paused", err, res)
	}
	gateErr = nil

	// 3. Reference source unknown: paused, nothing deleted.
	aged, err := NewStagingReclaimer(client, refs, gate, StagingReclaimerOptions{
		Now:    func() time.Time { return base.Add(48 * time.Hour) },
		MinAge: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewStagingReclaimer aged: %v", err)
	}
	unknown = true
	if res, err := aged.Sweep(ctx); !errors.Is(err, ErrCleanupPaused) || !res.Paused || res.Deleted != 0 {
		t.Fatalf("unknown-reference sweep: err=%v result=%+v, want paused", err, res)
	}
	if !exists(orphanA) || !exists(orphanB) || !exists(live) {
		t.Fatal("paused sweep deleted an object")
	}
	unknown = false

	// 4. Healthy pass: the two orphans go, the referenced staging object and
	//    the published object stay.
	res, err = aged.Sweep(ctx)
	if err != nil || res.Paused || res.Deleted != 2 {
		t.Fatalf("healthy sweep: err=%v result=%+v, want 2 deletions", err, res)
	}
	if res.Referenced != 1 {
		t.Fatalf("healthy sweep referenced = %d, want 1", res.Referenced)
	}
	if exists(orphanA) || exists(orphanB) {
		t.Fatal("healthy sweep left orphaned staging objects behind")
	}
	if !exists(live) || !exists(published) {
		t.Fatal("healthy sweep deleted a referenced or published object")
	}
	// 5. Second pass is a no-op.
	res, err = aged.Sweep(ctx)
	if err != nil || res.Paused || res.Deleted != 0 || res.Referenced != 1 {
		t.Fatalf("repeat sweep: err=%v result=%+v, want no deletions", err, res)
	}
}
