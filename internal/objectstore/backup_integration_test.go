package objectstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The recovery drill runs against a real S3-compatible service (same
// environment as TestIntegrationAgainstAS3Service) under its own key prefix,
// so the whole bucket is not involved and a skipped run never counts as a
// passed drill. It proves what the fake cannot: real upload/download digests,
// a real multipart object, deletion of every object and a restore whose
// verified digests match the paired control-plane snapshot.
//
//	EXECNOOK_S3_ENDPOINT=http://127.0.0.1:9002 \
//	EXECNOOK_S3_BUCKET=execnook-integration \
//	EXECNOOK_S3_ACCESS_KEY=... EXECNOOK_S3_SECRET_KEY=... \
//	go test -count=1 -run TestIntegrationBackupRecoveryDrill ./internal/objectstore/ -v
func TestIntegrationBackupRecoveryDrill(t *testing.T) {
	endpoint := os.Getenv("EXECNOOK_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("EXECNOOK_S3_ENDPOINT is not set: no real object store to drill against")
	}
	bucket := os.Getenv("EXECNOOK_S3_BUCKET")
	if bucket == "" {
		bucket = "execnook-integration"
	}
	prefix := fmt.Sprintf("drill-%d", time.Now().UnixNano())
	client, err := New(Config{
		Endpoint:  endpoint,
		Region:    envOr("EXECNOOK_S3_REGION", "us-east-1"),
		Bucket:    bucket,
		AccessKey: os.Getenv("EXECNOOK_S3_ACCESS_KEY"),
		SecretKey: os.Getenv("EXECNOOK_S3_SECRET_KEY"),
		Prefix:    prefix,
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
	created := map[string]bool{}
	t.Cleanup(func() {
		bg := context.Background()
		for key := range created {
			_, _ = client.Delete(bg, key)
		}
		_ = client.deleteBucketForTest(bg)
	})
	put := func(ns Namespace, id string, body []byte) string {
		t.Helper()
		key, err := client.Key(ns, id)
		if err != nil {
			t.Fatalf("Key: %v", err)
		}
		created[key] = true
		res, err := client.Upload(ctx, key, bytes.NewReader(body), UploadOptions{MaxBytes: int64(len(body))})
		if err != nil {
			t.Fatalf("Upload %s: %v", key, err)
		}
		sum := sha256.Sum256(body)
		if res.SHA256 != hex.EncodeToString(sum[:]) {
			t.Fatalf("upload digest for %s = %s, want %x", key, res.SHA256, sum)
		}
		return key
	}
	// The 5 MiB + 123 object takes the multipart path, whose digest can only be
	// verified against the recorded manifest value rather than object metadata.
	big := bytes.Repeat([]byte("0123456789abcdef"), (5<<20)/16)
	big = append(big, bytes.Repeat([]byte("Z"), 123)...)
	staged := []byte("staged upload bytes")
	logChunk := []byte("line one\nline two\n")
	targets := []struct {
		ns   Namespace
		id   string
		body []byte
	}{
		{NamespaceStaging, "upload-session-1", staged},
		{NamespacePublished, "artifact-1", big},
		{NamespaceLogs, "exec-7/000000000001-stdout.log", logChunk},
	}
	objects := make([]struct {
		key  string
		body []byte
	}, len(targets))
	for i, target := range targets {
		objects[i].key = put(target.ns, target.id, target.body)
		objects[i].body = target.body
	}
	controlPlane, err := json.Marshal(map[string]any{
		"snapshot":    "paired control-plane snapshot",
		"taken_at":    time.Now().UTC().Format(time.RFC3339),
		"bucket":      bucket,
		"objects_ref": len(objects),
	})
	if err != nil {
		t.Fatal(err)
	}

	backupDir := filepath.Join(t.TempDir(), "drill-backup")
	captured, err := CaptureBackup(ctx, client, BackupOptions{Dir: backupDir, ControlPlane: controlPlane})
	if err != nil {
		t.Fatalf("CaptureBackup: %v", err)
	}
	if captured.Objects != len(objects) || captured.Bytes != int64(len(objects[0].body)+len(objects[1].body)+len(objects[2].body)) {
		t.Fatalf("capture = objects %d bytes %d", captured.Objects, captured.Bytes)
	}

	report, err := VerifyBackup(backupDir)
	if err != nil {
		t.Fatalf("VerifyBackup: %v", err)
	}
	if !report.OK || len(report.Problems) != 0 || report.Objects != len(objects) || report.ControlPlaneSHA256 != captured.Manifest.ControlPlane.SHA256 {
		t.Fatalf("backup verification = %+v", report)
	}

	// Wipe every object from the real object store and check the gap shows up.
	for i := range objects {
		deleted, err := client.Delete(ctx, objects[i].key)
		if err != nil || !deleted {
			t.Fatalf("Delete %s: deleted=%v err=%v", objects[i].key, deleted, err)
		}
		delete(created, objects[i].key)
	}
	before, err := VerifyBackupAgainstStore(ctx, client, backupDir, StoreVerifyOptions{})
	if err != nil {
		t.Fatalf("store check after wipe: %v", err)
	}
	if !before.Complete || before.Checked != len(objects) || len(before.Missing) != len(objects) || before.Matched != 0 {
		t.Fatalf("store check after wipe = %+v, want all %d missing", before, len(objects))
	}

	restored, err := RestoreBackup(ctx, client, backupDir)
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if restored.BackupID != captured.Manifest.BackupID || restored.Restored != len(objects) || restored.Verified != len(objects) {
		t.Fatalf("restore = %+v", restored)
	}
	after, err := VerifyBackupAgainstStore(ctx, client, backupDir, StoreVerifyOptions{})
	if err != nil {
		t.Fatalf("store check after restore: %v", err)
	}
	if !after.Complete || after.Matched != len(objects) || len(after.Missing) != 0 || len(after.Mismatched) != 0 || len(after.Extra) != 0 {
		t.Fatalf("store check after restore = %+v", after)
	}
	// The restored multipart object is byte-identical, read back from the real
	// service with the digest recorded in the manifest.
	blobSHA := func(key string) string {
		t.Helper()
		for _, obj := range captured.Manifest.Objects {
			if obj.Key == key {
				return obj.SHA256
			}
		}
		t.Fatalf("manifest does not record %s", key)
		return ""
	}
	var got bytes.Buffer
	dl, err := client.Download(ctx, objects[1].key, &got, DownloadOptions{ExpectedSHA256: blobSHA(objects[1].key)})
	if err != nil {
		t.Fatalf("download restored multipart object: %v", err)
	}
	if !dl.Verified || !bytes.Equal(got.Bytes(), big) {
		t.Fatalf("restored multipart object differs: verified=%v bytes=%d", dl.Verified, got.Len())
	}

	// The drill is repeatable: running restore again yields the same store.
	if again, err := RestoreBackup(ctx, client, backupDir); err != nil || again.Restored != len(objects) || again.Verified != len(objects) {
		t.Fatalf("second restore = %+v, err=%v", again, err)
	}
	if check, err := VerifyBackupAgainstStore(ctx, client, backupDir, StoreVerifyOptions{}); err != nil || !check.Complete || check.Matched != len(objects) {
		t.Fatalf("store check after second restore = %+v, err=%v", check, err)
	}

	// A damaged backup copy is refused instead of restoring corrupt bytes.
	tamperPath := backupBlobPath(backupDir, blobSHA(objects[2].key))
	data, err := os.ReadFile(tamperPath)
	if err != nil {
		t.Fatalf("read blob: %v", err)
	}
	data[0] ^= 0xff
	if err := os.WriteFile(tamperPath, data, 0o600); err != nil {
		t.Fatalf("tamper blob: %v", err)
	}
	if bad, err := VerifyBackup(backupDir); err != nil || bad.OK {
		t.Fatalf("tampered backup verification = %+v, err=%v", bad, err)
	}
	if _, err := RestoreBackup(ctx, client, backupDir); !errors.Is(err, ErrBackupCorrupt) {
		t.Fatalf("restore of tampered backup error = %v, want ErrBackupCorrupt", err)
	}

	// Leave the gateway prefix empty for the next run.
	for _, obj := range objects {
		_, _ = client.Delete(ctx, obj.key)
	}
}
