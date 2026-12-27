package objectstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func seedBackupObject(t *testing.T, fake *fakeS3, client *Client, ns Namespace, id, body string) string {
	t.Helper()
	key, err := client.Key(ns, id)
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	fake.putObject(key, []byte(body), nil)
	return key
}

func TestCaptureBackupValidatesInputs(t *testing.T) {
	fake, client := newFakeClient(t)
	ctx := context.Background()
	seedBackupObject(t, fake, client, NamespacePublished, "p1", "one")
	dir := filepath.Join(t.TempDir(), "backup")

	if _, err := CaptureBackup(ctx, nil, BackupOptions{Dir: dir, ControlPlane: []byte("cp")}); !errors.Is(err, ErrBackupInvalid) {
		t.Fatalf("nil client error = %v, want ErrBackupInvalid", err)
	}
	if _, err := CaptureBackup(ctx, client, BackupOptions{ControlPlane: []byte("cp")}); !errors.Is(err, ErrBackupInvalid) {
		t.Fatalf("empty dir error = %v, want ErrBackupInvalid", err)
	}
	if _, err := CaptureBackup(ctx, client, BackupOptions{Dir: dir}); !errors.Is(err, ErrBackupInvalid) {
		t.Fatalf("missing control plane error = %v, want ErrBackupInvalid", err)
	}
	if _, err := CaptureBackup(ctx, client, BackupOptions{Dir: dir, ControlPlane: []byte("cp"), Namespaces: []Namespace{"other"}}); !errors.Is(err, ErrBackupInvalid) {
		t.Fatalf("unknown namespace error = %v, want ErrBackupInvalid", err)
	}
	if _, err := CaptureBackup(ctx, client, BackupOptions{Dir: dir, ControlPlane: []byte("cp"), MaxObjectBytes: -1}); !errors.Is(err, ErrBackupInvalid) {
		t.Fatalf("negative budget error = %v, want ErrBackupInvalid", err)
	}

	// The directory must be empty: a second backup never overwrites the first.
	if _, err := CaptureBackup(ctx, client, BackupOptions{Dir: dir, ControlPlane: []byte("cp")}); err != nil {
		t.Fatalf("capture: %v", err)
	}
	if _, err := CaptureBackup(ctx, client, BackupOptions{Dir: dir, ControlPlane: []byte("other")}); !errors.Is(err, ErrBackupInvalid) {
		t.Fatalf("non-empty directory error = %v, want ErrBackupInvalid", err)
	}
}

func TestBackupRoundTripVerifiesDigestsAndIsRepeatable(t *testing.T) {
	fake, client := newFakeClient(t)
	ctx := context.Background()
	shared := "same bytes in two namespaces"
	keys := []string{
		seedBackupObject(t, fake, client, NamespaceStaging, "u1", "staged-upload"),
		seedBackupObject(t, fake, client, NamespacePublished, "a1", shared),
		seedBackupObject(t, fake, client, NamespaceLogs, "exec/chunk-1", shared),
	}
	backupDir := filepath.Join(t.TempDir(), "bkp")
	controlPlane := []byte(`{"snapshot":"pg-dump-of-control-plane","at":"2026-12-27T00:00:00Z"}`)

	captured, err := CaptureBackup(ctx, client, BackupOptions{Dir: backupDir, ControlPlane: controlPlane})
	if err != nil {
		t.Fatalf("CaptureBackup: %v", err)
	}
	if captured.Objects != len(keys) {
		t.Fatalf("captured objects = %d, want %d", captured.Objects, len(keys))
	}
	if captured.UniqueBlobs != 2 {
		t.Fatalf("unique blobs = %d, want 2 (shared content deduplicated)", captured.UniqueBlobs)
	}
	if captured.Manifest.BackupID != "bkp-"+captured.Manifest.RootSHA256[:16] {
		t.Fatalf("backup id %q does not derive from root %q", captured.Manifest.BackupID, captured.Manifest.RootSHA256)
	}
	if len(captured.Manifest.Namespaces) != 3 || captured.Manifest.Namespaces[0] != "logs" {
		t.Fatalf("namespaces = %v, want sorted [logs published staging]", captured.Manifest.Namespaces)
	}
	for i := 1; i < len(captured.Manifest.Objects); i++ {
		if captured.Manifest.Objects[i-1].Key >= captured.Manifest.Objects[i].Key {
			t.Fatalf("manifest objects not sorted at %d", i)
		}
	}

	verify, err := VerifyBackup(backupDir)
	if err != nil {
		t.Fatalf("VerifyBackup: %v", err)
	}
	if !verify.OK || len(verify.Problems) != 0 {
		t.Fatalf("fresh backup problems: %v", verify.Problems)
	}
	loaded, err := LoadBackup(backupDir)
	if err != nil {
		t.Fatalf("LoadBackup: %v", err)
	}
	if loaded.BackupID != captured.Manifest.BackupID || loaded.RootSHA256 != captured.Manifest.RootSHA256 {
		t.Fatalf("loaded manifest does not match capture: %+v", loaded)
	}
	if got, err := os.ReadFile(filepath.Join(backupDir, "controlplane", captured.Manifest.ControlPlane.SHA256)); err != nil || !bytes.Equal(got, controlPlane) {
		t.Fatalf("paired control-plane snapshot not stored verbatim: err=%v", err)
	}

	// Disaster: every object disappears from the store.
	for _, key := range keys {
		if _, err := client.Delete(ctx, key); err != nil {
			t.Fatalf("Delete %s: %v", key, err)
		}
	}
	before, err := VerifyBackupAgainstStore(ctx, client, backupDir, StoreVerifyOptions{})
	if err != nil {
		t.Fatalf("store check before restore: %v", err)
	}
	if !before.Complete || before.Checked != len(keys) || len(before.Missing) != len(keys) || before.Matched != 0 {
		t.Fatalf("store check after wipe = %+v, want all %d missing", before, len(keys))
	}

	restore, err := RestoreBackup(ctx, client, backupDir)
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if restore.BackupID != captured.Manifest.BackupID || restore.Restored != len(keys) || restore.Verified != len(keys) {
		t.Fatalf("restore report = %+v", restore)
	}
	if restore.ControlPlaneSHA256 != captured.Manifest.ControlPlane.SHA256 {
		t.Fatalf("restore returned control-plane digest %s, want %s", restore.ControlPlaneSHA256, captured.Manifest.ControlPlane.SHA256)
	}
	after, err := VerifyBackupAgainstStore(ctx, client, backupDir, StoreVerifyOptions{})
	if err != nil {
		t.Fatalf("store check after restore: %v", err)
	}
	if !after.Complete || after.Matched != len(keys) || len(after.Missing) != 0 || len(after.Mismatched) != 0 || len(after.Extra) != 0 {
		t.Fatalf("store check after restore = %+v", after)
	}
	// The restored bytes are the backed up bytes, not just present keys.
	byKey := map[string]BackupObject{}
	for _, obj := range captured.Manifest.Objects {
		byKey[obj.Key] = obj
	}
	for _, key := range keys {
		obj, ok := fake.object(key)
		if !ok {
			t.Fatalf("restored key %s missing from the service", key)
		}
		if string(obj.body) != string(mustBackupBlob(t, backupDir, byKey[key])) {
			t.Fatalf("restored body for %s differs from the backup blob", key)
		}
	}

	// Repeating the drill is safe: a second restore produces the same store.
	again, err := RestoreBackup(ctx, client, backupDir)
	if err != nil {
		t.Fatalf("second RestoreBackup: %v", err)
	}
	if again.Restored != len(keys) || again.Verified != len(keys) || again.BackupID != restore.BackupID {
		t.Fatalf("second restore = %+v, want identical counts", again)
	}
	if check, err := VerifyBackupAgainstStore(ctx, client, backupDir, StoreVerifyOptions{}); err != nil || !check.Complete || check.Matched != len(keys) {
		t.Fatalf("store check after second restore = %+v, err=%v", check, err)
	}
}

func mustBackupBlob(t *testing.T, dir string, obj BackupObject) []byte {
	t.Helper()
	data, err := os.ReadFile(backupBlobPath(dir, obj.SHA256))
	if err != nil {
		t.Fatalf("read blob for %s: %v", obj.Key, err)
	}
	return data
}

func TestVerifyBackupDetectsTamperingAndPairingMismatch(t *testing.T) {
	fake, client := newFakeClient(t)
	ctx := context.Background()
	seedBackupObject(t, fake, client, NamespacePublished, "a1", "artifact-a")
	seedBackupObject(t, fake, client, NamespacePublished, "a2", "artifact-b")
	controlPlane := []byte("control-plane-snapshot")

	capture := func(t *testing.T) (string, BackupManifest) {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "bkp")
		res, err := CaptureBackup(ctx, client, BackupOptions{Dir: dir, ControlPlane: controlPlane})
		if err != nil {
			t.Fatalf("CaptureBackup: %v", err)
		}
		return dir, res.Manifest
	}
	problemKinds := func(report BackupReport) map[string]int {
		out := map[string]int{}
		for _, p := range report.Problems {
			out[p.Kind]++
		}
		return out
	}

	t.Run("damaged blob refuses restore as corrupt", func(t *testing.T) {
		dir, manifest := capture(t)
		blobPath := backupBlobPath(dir, manifest.Objects[0].SHA256)
		if err := os.WriteFile(blobPath, []byte("tampered-bytes"), 0o600); err != nil {
			t.Fatal(err)
		}
		report, err := VerifyBackup(dir)
		if err != nil {
			t.Fatalf("VerifyBackup: %v", err)
		}
		if report.OK {
			t.Fatal("tampered blob passed verification")
		}
		kinds := problemKinds(report)
		if kinds[ProblemBlobDigest]+kinds[ProblemBlobSize] == 0 {
			t.Fatalf("problems = %v, want a blob digest or size problem", report.Problems)
		}
		if _, err := RestoreBackup(ctx, client, dir); !errors.Is(err, ErrBackupCorrupt) || errors.Is(err, ErrBackupPairing) {
			t.Fatalf("restore of tampered blob error = %v, want ErrBackupCorrupt without pairing", err)
		}
	})

	t.Run("missing blob refuses restore", func(t *testing.T) {
		dir, manifest := capture(t)
		if err := os.Remove(backupBlobPath(dir, manifest.Objects[1].SHA256)); err != nil {
			t.Fatal(err)
		}
		report, err := VerifyBackup(dir)
		if err != nil {
			t.Fatalf("VerifyBackup: %v", err)
		}
		if report.OK || problemKinds(report)[ProblemMissingBlob] != 1 {
			t.Fatalf("problems = %v, want one missing blob", report.Problems)
		}
		if _, err := RestoreBackup(ctx, client, dir); !errors.Is(err, ErrBackupCorrupt) {
			t.Fatalf("restore with missing blob error = %v, want ErrBackupCorrupt", err)
		}
	})

	t.Run("orphan blob is reported", func(t *testing.T) {
		dir, _ := capture(t)
		stray := backupBlobPath(dir, strings.Repeat("a", 64))
		if err := os.WriteFile(stray, []byte("stray"), 0o600); err != nil {
			t.Fatal(err)
		}
		report, err := VerifyBackup(dir)
		if err != nil {
			t.Fatalf("VerifyBackup: %v", err)
		}
		if report.OK || problemKinds(report)[ProblemOrphanBlob] != 1 {
			t.Fatalf("problems = %v, want one orphan blob", report.Problems)
		}
	})

	t.Run("replaced control-plane snapshot breaks pairing", func(t *testing.T) {
		dir, manifest := capture(t)
		cpPath := backupControlPath(dir, manifest.ControlPlane.SHA256)
		if err := os.WriteFile(cpPath, []byte("different-control-plane-snapshot"), 0o600); err != nil {
			t.Fatal(err)
		}
		report, err := VerifyBackup(dir)
		if err != nil {
			t.Fatalf("VerifyBackup: %v", err)
		}
		if report.OK || problemKinds(report)[ProblemControlPlane] == 0 {
			t.Fatalf("problems = %v, want a control-plane pairing problem", report.Problems)
		}
		if _, err := RestoreBackup(ctx, client, dir); !errors.Is(err, ErrBackupPairing) || !errors.Is(err, ErrBackupCorrupt) {
			t.Fatalf("restore with replaced snapshot error = %v, want ErrBackupPairing and ErrBackupCorrupt", err)
		}
	})

	t.Run("edited manifest root breaks pairing", func(t *testing.T) {
		dir, manifest := capture(t)
		manifest.Objects = append([]BackupObject(nil), manifest.Objects[:1]...)
		// The manifest now claims a different object set while keeping the old
		// root; VerifyBackup recomputes the root from content and rejects it.
		raw, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, backupManifestFile), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		report, err := VerifyBackup(dir)
		if err != nil {
			t.Fatalf("VerifyBackup: %v", err)
		}
		if report.OK || problemKinds(report)[ProblemRootDigest] == 0 || problemKinds(report)[ProblemBackupID] == 0 {
			t.Fatalf("problems = %v, want root digest and backup id problems", report.Problems)
		}
		if _, err := RestoreBackup(ctx, client, dir); !errors.Is(err, ErrBackupPairing) {
			t.Fatalf("restore with edited manifest error = %v, want ErrBackupPairing", err)
		}
	})

	t.Run("malformed manifest is rejected", func(t *testing.T) {
		dir, _ := capture(t)
		if err := os.WriteFile(filepath.Join(dir, backupManifestFile), []byte(`{"format_version":99}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadBackup(dir); !errors.Is(err, ErrBackupInvalid) {
			t.Fatalf("LoadBackup with unknown version error = %v, want ErrBackupInvalid", err)
		}
		if _, err := RestoreBackup(ctx, client, dir); !errors.Is(err, ErrBackupInvalid) {
			t.Fatalf("restore with malformed manifest error = %v, want ErrBackupInvalid", err)
		}
	})
}

func TestCaptureBackupRefusesIncompleteListingAndOversize(t *testing.T) {
	fake, client := newFakeClient(t)
	ctx := context.Background()
	seedBackupObject(t, fake, client, NamespacePublished, "a1", "body-one")
	seedBackupObject(t, fake, client, NamespacePublished, "a2", "body-two")

	// A bounded listing that cannot see every page must not yield a backup.
	fake.listPageSize = 1
	if _, err := CaptureBackup(ctx, client, BackupOptions{
		Dir: filepath.Join(t.TempDir(), "bkp"), ControlPlane: []byte("cp"), MaxPages: 1,
	}); !errors.Is(err, ErrIncompleteListing) {
		t.Fatalf("incomplete listing error = %v, want ErrIncompleteListing", err)
	}
	fake.listPageSize = 0

	if _, err := CaptureBackup(ctx, client, BackupOptions{
		Dir: filepath.Join(t.TempDir(), "bkp"), ControlPlane: []byte("cp"), MaxObjectBytes: 4,
	}); !errors.Is(err, ErrBackupInvalid) {
		t.Fatalf("per-object budget error = %v, want ErrBackupInvalid", err)
	}
	if _, err := CaptureBackup(ctx, client, BackupOptions{
		Dir: filepath.Join(t.TempDir(), "bkp"), ControlPlane: []byte("cp"), MaxTotalBytes: 10,
	}); err == nil {
		t.Fatal("total budget smaller than the objects succeeded, want an error")
	}
}

func TestVerifyBackupAgainstStoreReportsMismatchAndExtra(t *testing.T) {
	fake, client := newFakeClient(t)
	ctx := context.Background()
	keyA := seedBackupObject(t, fake, client, NamespacePublished, "a1", "artifact-a")
	seedBackupObject(t, fake, client, NamespacePublished, "a2", "artifact-second")
	keyB := seedBackupObject(t, fake, client, NamespaceLogs, "exec/chunk-1", "log-chunk")
	dir := filepath.Join(t.TempDir(), "bkp")
	manifest, err := CaptureBackup(ctx, client, BackupOptions{Dir: dir, ControlPlane: []byte("cp")})
	if err != nil {
		t.Fatalf("CaptureBackup: %v", err)
	}

	// Same length, different bytes: only a digest check notices.
	fake.putObject(keyA, []byte("artifact-X"), nil)
	extraKey := seedBackupObject(t, fake, client, NamespaceStaging, "extra", "unexpected")
	report, err := VerifyBackupAgainstStore(ctx, client, dir, StoreVerifyOptions{})
	if err != nil {
		t.Fatalf("VerifyBackupAgainstStore: %v", err)
	}
	if !report.Complete || report.Checked != 3 || report.Matched != 2 {
		t.Fatalf("report = %+v, want 3 checked and 2 matched", report)
	}
	if len(report.Mismatched) != 1 || report.Mismatched[0] != keyA {
		t.Fatalf("mismatched = %v, want [%s]", report.Mismatched, keyA)
	}
	if len(report.Missing) != 0 {
		t.Fatalf("missing = %v, want none", report.Missing)
	}
	if len(report.Extra) != 1 || report.Extra[0] != extraKey {
		t.Fatalf("extra = %v, want [%s]", report.Extra, extraKey)
	}
	if report.BackupID != manifest.Manifest.BackupID {
		t.Fatalf("backup id = %q", report.BackupID)
	}

	// An incomplete listing must not be reported as a clean comparison.
	fake.listPageSize = 1
	if _, err := VerifyBackupAgainstStore(ctx, client, dir, StoreVerifyOptions{MaxPages: 1}); !errors.Is(err, ErrIncompleteListing) {
		t.Fatalf("incomplete store listing error = %v, want ErrIncompleteListing", err)
	}
	fake.listPageSize = 0

	// Restore repairs the mismatched object; the extra object stays visible.
	if _, err := RestoreBackup(ctx, client, dir); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	fixed, err := VerifyBackupAgainstStore(ctx, client, dir, StoreVerifyOptions{})
	if err != nil {
		t.Fatalf("store check after repair: %v", err)
	}
	if fixed.Matched != 3 || len(fixed.Mismatched) != 0 || len(fixed.Extra) != 1 {
		t.Fatalf("store check after repair = %+v, want all matched and one extra", fixed)
	}
	if obj, ok := fake.object(keyB); !ok || string(obj.body) != "log-chunk" {
		t.Fatalf("log chunk not intact: ok=%v keys=%s", ok, strings.Join([]string{keyA, keyB}, ","))
	}
}
