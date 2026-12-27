package objectstore

// Paired backups, restore and integrity verification for the object store.
//
// A backup is only recoverable when the object bytes and the control-plane
// snapshot that names them belong together. Capture therefore records both
// sides in one manifest: a copy of the control-plane snapshot (the database
// dump or equivalent pairing artefact) and every object of the configured
// namespaces with its measured size and SHA-256. The manifest's root digest
// covers both sides, so editing either half breaks the pairing and a restore
// refuses to run instead of resurrecting objects for the wrong database.
//
// Objects are stored content-addressed (blobs/<sha256>) so a backup of many
// identical chunks stays bounded, and capture refuses to produce a backup from
// an incomplete namespace listing or from an object whose bytes changed while
// it was being read. Restore re-uploads every object and downloads it back to
// compare the recorded digest before reporting success; running the same
// backup twice is safe (uploads are idempotent) which is what makes the
// recovery drill repeatable.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Errors callers branch on for backup operations.
var (
	// ErrBackupInvalid means a backup request or manifest is malformed: missing
	// pairing snapshot, bad directory, or a manifest that fails schema checks.
	ErrBackupInvalid = errors.New("objectstore: invalid backup")
	// ErrBackupCorrupt means the backup directory fails its own integrity or
	// pairing check; nothing is restored from it.
	ErrBackupCorrupt = errors.New("objectstore: backup integrity check failed")
	// ErrBackupPairing means the control-plane snapshot and the object set do
	// not belong together (digest, size or root mismatch).
	ErrBackupPairing = errors.New("objectstore: backup pairing mismatch")
)

const (
	backupFormatVersion = 1
	backupManifestFile  = "manifest.json"
	backupBlobsDir      = "blobs"
	backupControlDir    = "controlplane"
	maxManifestBytes    = 4 << 20
)

// Problem kinds reported by VerifyBackup.
const (
	ProblemRootDigest    = "root_digest"
	ProblemBackupID      = "backup_id"
	ProblemControlPlane  = "control_plane"
	ProblemMissingBlob   = "missing_blob"
	ProblemBlobSize      = "blob_size"
	ProblemBlobDigest    = "blob_digest"
	ProblemOrphanBlob    = "orphan_blob"
	problemDetailMaxSize = 256
)

// BackupControlPlane identifies the control-plane snapshot a backup is paired
// with. The snapshot bytes are copied into the backup directory so a restore
// has both halves of the pair.
type BackupControlPlane struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// BackupObject is one object recorded in a backup manifest.
type BackupObject struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// BackupManifest is the self-describing index of one backup directory.
type BackupManifest struct {
	FormatVersion int                `json:"format_version"`
	BackupID      string             `json:"backup_id"`
	CreatedAt     string             `json:"created_at"`
	Namespaces    []string           `json:"namespaces"`
	ControlPlane  BackupControlPlane `json:"control_plane"`
	Objects       []BackupObject     `json:"objects"`
	RootSHA256    string             `json:"root_sha256"`
}

// BackupOptions configures CaptureBackup.
type BackupOptions struct {
	// Dir is the backup directory to create; it must not exist or be empty.
	Dir string
	// ControlPlane is the control-plane snapshot bytes this backup is paired
	// with. It is required: a backup without its database half cannot be
	// restored safely.
	ControlPlane []byte
	// Namespaces restricts which object families are captured. Empty means all
	// three namespaces (staging, published, logs).
	Namespaces []Namespace
	// Now is the clock written to CreatedAt. Zero means time.Now.
	Now func() time.Time
	// MaxPages and PageSize bound the namespace listings; an incomplete
	// listing refuses the backup.
	MaxPages int
	PageSize int
	// MaxObjectBytes bounds a single downloaded object. Zero means the size
	// reported by the listing.
	MaxObjectBytes int64
	// MaxTotalBytes bounds the logical bytes captured across all objects. Zero
	// means no total budget.
	MaxTotalBytes int64
}

// BackupResult reports what CaptureBackup wrote.
type BackupResult struct {
	Manifest    BackupManifest
	Dir         string
	Objects     int
	UniqueBlobs int
	Bytes       int64
	StoredBytes int64
}

// BackupProblem is one integrity or pairing finding from VerifyBackup.
type BackupProblem struct {
	Kind   string
	Target string
	Detail string
}

func (p BackupProblem) String() string {
	if p.Target != "" {
		return fmt.Sprintf("%s(%s): %s", p.Kind, p.Target, p.Detail)
	}
	return fmt.Sprintf("%s: %s", p.Kind, p.Detail)
}

// BackupReport is the result of VerifyBackup.
type BackupReport struct {
	BackupID           string
	OK                 bool
	Objects            int
	Blobs              int
	ControlPlaneSHA256 string
	Problems           []BackupProblem
}

// RestoreReport reports what RestoreBackup wrote and verified.
type RestoreReport struct {
	BackupID           string
	ControlPlaneSHA256 string
	Restored           int
	Verified           int
	Bytes              int64
}

// StoreVerifyOptions tunes VerifyBackupAgainstStore.
type StoreVerifyOptions struct {
	MaxPages int
	PageSize int
}

// StoreCheckReport compares a backup manifest against a live object store.
type StoreCheckReport struct {
	BackupID   string
	Checked    int
	Matched    int
	Missing    []string
	Mismatched []string
	Extra      []string
	Complete   bool
}

// backupRootDigest is the canonical digest over the pairing snapshot and the
// sorted object set. Keys are validated without whitespace, so the line format
// is unambiguous.
func backupRootDigest(cp BackupControlPlane, objects []BackupObject) string {
	h := sha256.New()
	fmt.Fprintf(h, "execnook-backup-v%d\n", backupFormatVersion)
	fmt.Fprintf(h, "control-plane %d %s\n", cp.Size, cp.SHA256)
	for _, obj := range objects {
		fmt.Fprintf(h, "object %d %s %s\n", obj.Size, obj.SHA256, obj.Key)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func backupIDForRoot(root string) string {
	if len(root) < 16 {
		return "bkp-" + root
	}
	return "bkp-" + root[:16]
}

func isHexDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func backupBlobPath(dir, sum string) string {
	return filepath.Join(dir, backupBlobsDir, sum)
}

func backupControlPath(dir, sum string) string {
	return filepath.Join(dir, backupControlDir, sum)
}

// canonicalNamespaces returns a sorted, de-duplicated namespace list or an
// error for unknown names.
func canonicalNamespaces(in []Namespace) ([]Namespace, error) {
	if len(in) == 0 {
		in = []Namespace{NamespaceStaging, NamespacePublished, NamespaceLogs}
	}
	seen := map[Namespace]bool{}
	out := make([]Namespace, 0, len(in))
	for _, ns := range in {
		if !validNamespace(ns) {
			return nil, fmt.Errorf("%w: unknown namespace %q", ErrBackupInvalid, string(ns))
		}
		if !seen[ns] {
			seen[ns] = true
			out = append(out, ns)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// blobBudgetWriter fails once more than limit bytes are written; a negative
// limit is not used (callers pass the exact remaining budget).
type blobBudgetWriter struct {
	w       io.Writer
	limit   int64
	written int64
}

var errBlobOverBudget = errors.New("objectstore: object exceeds the backup byte budget")

func (b *blobBudgetWriter) Write(p []byte) (int, error) {
	if b.limit >= 0 && b.written+int64(len(p)) > b.limit {
		return 0, errBlobOverBudget
	}
	n, err := b.w.Write(p)
	b.written += int64(n)
	return n, err
}

// CaptureBackup lists every object of the selected namespaces, copies the
// bytes into a content-addressed backup directory and writes a manifest paired
// with the supplied control-plane snapshot.
func CaptureBackup(ctx context.Context, client *Client, opts BackupOptions) (BackupResult, error) {
	var result BackupResult
	if client == nil {
		return result, fmt.Errorf("%w: a backup needs an object store client", ErrBackupInvalid)
	}
	if strings.TrimSpace(opts.Dir) == "" {
		return result, fmt.Errorf("%w: a backup needs a directory", ErrBackupInvalid)
	}
	if len(opts.ControlPlane) == 0 {
		return result, fmt.Errorf("%w: a backup needs the paired control-plane snapshot", ErrBackupInvalid)
	}
	if opts.MaxObjectBytes < 0 || opts.MaxTotalBytes < 0 {
		return result, fmt.Errorf("%w: byte budgets must not be negative", ErrBackupInvalid)
	}
	namespaces, err := canonicalNamespaces(opts.Namespaces)
	if err != nil {
		return result, err
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	dir := filepath.Clean(opts.Dir)

	if entries, err := os.ReadDir(dir); err == nil {
		if len(entries) != 0 {
			return result, fmt.Errorf("%w: backup directory %s is not empty", ErrBackupInvalid, dir)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return result, fmt.Errorf("%w: backup directory: %v", ErrBackupInvalid, err)
	}
	blobsDir := filepath.Join(dir, backupBlobsDir)
	controlDir := filepath.Join(dir, backupControlDir)
	for _, d := range []string{dir, blobsDir, controlDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return result, fmt.Errorf("%w: create backup directory: %v", ErrBackupInvalid, err)
		}
	}

	objects := make([]BackupObject, 0)
	seenBlobs := map[string]int64{}
	totalBytes := int64(0)
	for _, ns := range namespaces {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		listing, err := client.ListObjects(ctx, ns, ListOptions{MaxPages: opts.MaxPages, PageSize: opts.PageSize})
		if err != nil {
			return result, fmt.Errorf("objectstore: backup list %s: %w", ns, err)
		}
		if !listing.Complete {
			return result, fmt.Errorf("objectstore: backup refused: %w: %s listing is incomplete (%d objects in %d pages)",
				ErrIncompleteListing, ns, len(listing.Objects), listing.Pages)
		}
		for _, listed := range listing.Objects {
			if err := ctx.Err(); err != nil {
				return result, err
			}
			if err := validateKey(listed.Key); err != nil {
				return result, fmt.Errorf("%w: listed key %q: %v", ErrBackupInvalid, listed.Key, err)
			}
			if !client.keyInNamespace(ns, listed.Key) {
				return result, fmt.Errorf("%w: listed key %q is outside namespace %s", ErrBackupInvalid, listed.Key, ns)
			}
			allow := listed.Size
			if opts.MaxObjectBytes > 0 && opts.MaxObjectBytes < allow {
				allow = opts.MaxObjectBytes
			}
			if opts.MaxTotalBytes > 0 {
				remaining := opts.MaxTotalBytes - totalBytes
				if remaining < 0 {
					remaining = 0
				}
				if remaining < allow {
					allow = remaining
				}
			}
			size, sum, err := captureBackupBlob(ctx, client, dir, blobsDir, listed.Key, allow)
			if err != nil {
				return result, err
			}
			if size != listed.Size {
				return result, fmt.Errorf("%w: object %s changed during capture: listed %d bytes, read %d",
					ErrChecksumMismatch, listed.Key, listed.Size, size)
			}
			if _, ok := seenBlobs[sum]; !ok {
				seenBlobs[sum] = size
				result.UniqueBlobs++
				result.StoredBytes += size
			}
			totalBytes += size
			if opts.MaxTotalBytes > 0 && totalBytes > opts.MaxTotalBytes {
				return result, fmt.Errorf("%w: backup exceeds %d bytes", errBlobOverBudget, opts.MaxTotalBytes)
			}
			objects = append(objects, BackupObject{Key: listed.Key, Size: size, SHA256: sum})
		}
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })

	cpSum := sha256Hex(opts.ControlPlane)
	cpPath := backupControlPath(dir, cpSum)
	if err := writeBackupFile(cpPath, opts.ControlPlane); err != nil {
		return result, err
	}
	cp := BackupControlPlane{SHA256: cpSum, Size: int64(len(opts.ControlPlane))}
	root := backupRootDigest(cp, objects)
	nsNames := make([]string, len(namespaces))
	for i, ns := range namespaces {
		nsNames[i] = string(ns)
	}
	manifest := BackupManifest{
		FormatVersion: backupFormatVersion,
		BackupID:      backupIDForRoot(root),
		CreatedAt:     now().UTC().Format(time.RFC3339),
		Namespaces:    nsNames,
		ControlPlane:  cp,
		Objects:       objects,
		RootSHA256:    root,
	}
	if err := writeBackupManifest(dir, manifest); err != nil {
		return result, err
	}
	result.Manifest = manifest
	result.Dir = dir
	result.Objects = len(objects)
	result.Bytes = totalBytes
	return result, nil
}

// captureBackupBlob downloads one object into a temp file under blobsDir,
// enforces the byte budget, and moves it to its content-addressed name. It
// returns the measured size and digest.
func captureBackupBlob(ctx context.Context, client *Client, dir, blobsDir, key string, budget int64) (int64, string, error) {
	tmp, err := os.CreateTemp(blobsDir, ".tmp-*")
	if err != nil {
		return 0, "", fmt.Errorf("objectstore: backup create temp blob: %w", err)
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpName)
		}
	}()
	writer := &blobBudgetWriter{w: tmp, limit: budget}
	res, err := client.Download(ctx, key, writer, DownloadOptions{})
	if err != nil {
		_ = tmp.Close()
		if errors.Is(err, errBlobOverBudget) {
			return 0, "", fmt.Errorf("%w: object %s exceeds the backup byte budget of %d bytes", ErrBackupInvalid, key, budget)
		}
		return 0, "", fmt.Errorf("objectstore: backup capture %s: %w", key, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return 0, "", fmt.Errorf("objectstore: backup sync %s: %w", key, err)
	}
	if err := tmp.Close(); err != nil {
		return 0, "", fmt.Errorf("objectstore: backup close %s: %w", key, err)
	}
	if !isHexDigest(res.SHA256) {
		return 0, "", fmt.Errorf("%w: object %s has no measured digest", ErrBackupCorrupt, key)
	}
	blobPath := backupBlobPath(dir, res.SHA256)
	if existing, err := os.Stat(blobPath); err == nil && existing.Size() == res.Size {
		sum, _, herr := backupFileDigest(blobPath)
		if herr == nil && sum == res.SHA256 {
			_ = os.Remove(tmpName)
			committed = true
			return res.Size, res.SHA256, nil
		}
	}
	if err := os.Rename(tmpName, blobPath); err != nil {
		return 0, "", fmt.Errorf("objectstore: backup store blob %s: %w", res.SHA256, err)
	}
	committed = true
	return res.Size, res.SHA256, nil
}

func backupFileDigest(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func writeBackupFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if info, err := os.Stat(path); err == nil && info.Size() == int64(len(data)) {
		if sum, size, derr := backupFileDigest(path); derr == nil && size == int64(len(data)) && sum == sha256Hex(data) {
			return nil
		}
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return fmt.Errorf("objectstore: backup write %s: %w", path, err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("objectstore: backup write %s: %w", path, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("objectstore: backup write %s: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objectstore: backup write %s: %w", path, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("objectstore: backup write %s: %w", path, err)
	}
	return nil
}

func writeBackupManifest(dir string, manifest BackupManifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("%w: encode manifest: %v", ErrBackupInvalid, err)
	}
	data = append(data, '\n')
	return writeBackupFile(filepath.Join(dir, backupManifestFile), data)
}

// LoadBackup reads and schema-checks the manifest of a backup directory. It
// does not verify blob or pairing integrity; VerifyBackup does that.
func LoadBackup(dir string) (BackupManifest, error) {
	var manifest BackupManifest
	if strings.TrimSpace(dir) == "" {
		return manifest, fmt.Errorf("%w: a backup needs a directory", ErrBackupInvalid)
	}
	path := filepath.Join(filepath.Clean(dir), backupManifestFile)
	info, err := os.Stat(path)
	if err != nil {
		return manifest, fmt.Errorf("%w: read manifest: %v", ErrBackupInvalid, err)
	}
	if info.Size() > maxManifestBytes {
		return manifest, fmt.Errorf("%w: manifest is larger than %d bytes", ErrBackupInvalid, maxManifestBytes)
	}
	f, err := os.Open(path)
	if err != nil {
		return manifest, fmt.Errorf("%w: read manifest: %v", ErrBackupInvalid, err)
	}
	defer func() { _ = f.Close() }()
	dec := json.NewDecoder(io.LimitReader(f, maxManifestBytes+1))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&manifest); err != nil {
		return manifest, fmt.Errorf("%w: decode manifest: %v", ErrBackupInvalid, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return manifest, fmt.Errorf("%w: manifest has trailing data", ErrBackupInvalid)
	}
	if err := validateBackupManifest(manifest); err != nil {
		return BackupManifest{}, err
	}
	return manifest, nil
}

func validateBackupManifest(m BackupManifest) error {
	if m.FormatVersion != backupFormatVersion {
		return fmt.Errorf("%w: unsupported format version %d", ErrBackupInvalid, m.FormatVersion)
	}
	if m.BackupID == "" {
		return fmt.Errorf("%w: manifest has no backup id", ErrBackupInvalid)
	}
	if !isHexDigest(m.ControlPlane.SHA256) || m.ControlPlane.Size < 0 {
		return fmt.Errorf("%w: manifest control-plane pairing is malformed", ErrBackupInvalid)
	}
	if !isHexDigest(m.RootSHA256) {
		return fmt.Errorf("%w: manifest root digest is malformed", ErrBackupInvalid)
	}
	if len(m.Namespaces) == 0 {
		return fmt.Errorf("%w: manifest names no namespaces", ErrBackupInvalid)
	}
	for _, ns := range m.Namespaces {
		if !validNamespace(Namespace(ns)) {
			return fmt.Errorf("%w: manifest names unknown namespace %q", ErrBackupInvalid, ns)
		}
	}
	prev := ""
	for i, obj := range m.Objects {
		if err := validateKey(obj.Key); err != nil {
			return fmt.Errorf("%w: manifest object %d key: %v", ErrBackupInvalid, i, err)
		}
		if !isHexDigest(obj.SHA256) || obj.Size < 0 {
			return fmt.Errorf("%w: manifest object %s is malformed", ErrBackupInvalid, obj.Key)
		}
		if i > 0 && obj.Key <= prev {
			return fmt.Errorf("%w: manifest objects are not in strict key order at %q", ErrBackupInvalid, obj.Key)
		}
		prev = obj.Key
	}
	return nil
}

func trimDetail(s string) string {
	if len(s) > problemDetailMaxSize {
		return s[:problemDetailMaxSize]
	}
	return s
}

// VerifyBackup checks a backup directory against its manifest: the root digest
// and backup id, the paired control-plane snapshot, every referenced blob and
// stray blobs. Any problem makes OK false; the returned error is only for an
// unreadable or malformed manifest.
func VerifyBackup(dir string) (BackupReport, error) {
	var report BackupReport
	manifest, err := LoadBackup(dir)
	if err != nil {
		return report, err
	}
	clean := filepath.Clean(dir)
	report.BackupID = manifest.BackupID
	report.Objects = len(manifest.Objects)
	report.ControlPlaneSHA256 = manifest.ControlPlane.SHA256

	root := backupRootDigest(manifest.ControlPlane, manifest.Objects)
	if root != manifest.RootSHA256 {
		report.Problems = append(report.Problems, BackupProblem{
			Kind:   ProblemRootDigest,
			Detail: fmt.Sprintf("manifest root %s does not match content %s", manifest.RootSHA256, root),
		})
	}
	if want := backupIDForRoot(root); manifest.BackupID != want {
		report.Problems = append(report.Problems, BackupProblem{
			Kind:   ProblemBackupID,
			Target: manifest.BackupID,
			Detail: fmt.Sprintf("backup id does not match content (want %s)", want),
		})
	}

	cpPath := backupControlPath(clean, manifest.ControlPlane.SHA256)
	cpSum, cpSize, cpErr := backupFileDigest(cpPath)
	switch {
	case cpErr != nil:
		report.Problems = append(report.Problems, BackupProblem{
			Kind:   ProblemControlPlane,
			Target: manifest.ControlPlane.SHA256,
			Detail: fmt.Sprintf("control-plane snapshot unreadable: %v", cpErr),
		})
	case cpSize != manifest.ControlPlane.Size:
		report.Problems = append(report.Problems, BackupProblem{
			Kind:   ProblemControlPlane,
			Target: manifest.ControlPlane.SHA256,
			Detail: fmt.Sprintf("control-plane snapshot is %d bytes, manifest pairs %d", cpSize, manifest.ControlPlane.Size),
		})
	case cpSum != manifest.ControlPlane.SHA256:
		report.Problems = append(report.Problems, BackupProblem{
			Kind:   ProblemControlPlane,
			Target: manifest.ControlPlane.SHA256,
			Detail: fmt.Sprintf("control-plane snapshot digest %s does not match the manifest", cpSum),
		})
	}

	referenced := map[string]bool{}
	for _, obj := range manifest.Objects {
		referenced[obj.SHA256] = true
		blobPath := backupBlobPath(clean, obj.SHA256)
		sum, size, berr := backupFileDigest(blobPath)
		switch {
		case berr != nil:
			report.Problems = append(report.Problems, BackupProblem{
				Kind:   ProblemMissingBlob,
				Target: obj.Key,
				Detail: fmt.Sprintf("blob %s unreadable: %v", obj.SHA256, berr),
			})
		case size != obj.Size:
			report.Problems = append(report.Problems, BackupProblem{
				Kind:   ProblemBlobSize,
				Target: obj.Key,
				Detail: fmt.Sprintf("blob %s is %d bytes, manifest records %d", obj.SHA256, size, obj.Size),
			})
		case sum != obj.SHA256:
			report.Problems = append(report.Problems, BackupProblem{
				Kind:   ProblemBlobDigest,
				Target: obj.Key,
				Detail: fmt.Sprintf("blob %s digested to %s", obj.SHA256, sum),
			})
		}
	}
	report.Blobs = len(referenced)

	entries, err := os.ReadDir(filepath.Join(clean, backupBlobsDir))
	if err == nil {
		for _, entry := range entries {
			name := entry.Name()
			if strings.HasPrefix(name, ".tmp-") {
				continue
			}
			if !referenced[name] {
				report.Problems = append(report.Problems, BackupProblem{
					Kind:   ProblemOrphanBlob,
					Target: name,
					Detail: "blob is not referenced by the manifest",
				})
			}
		}
	}
	report.OK = len(report.Problems) == 0
	return report, nil
}

func backupProblemSummary(problems []BackupProblem) string {
	parts := make([]string, 0, len(problems))
	for i, p := range problems {
		if i == 3 {
			parts = append(parts, fmt.Sprintf("and %d more", len(problems)-i))
			break
		}
		parts = append(parts, trimDetail(p.String()))
	}
	return strings.Join(parts, "; ")
}

// pairingProblems reports whether any problem breaks the pairing between the
// control-plane snapshot and the objects (as opposed to a damaged blob only).
func pairingProblems(problems []BackupProblem) (pairing bool, corrupt bool) {
	for _, p := range problems {
		corrupt = true
		switch p.Kind {
		case ProblemRootDigest, ProblemBackupID, ProblemControlPlane:
			pairing = true
		}
	}
	return pairing, corrupt
}

// RestoreBackup uploads every object of a verified backup to client and
// downloads it back to compare the recorded digest. Restoring the same backup
// twice is safe; the first mirror problem found stops the restore with an
// error so a caller never believes a broken backup was restored.
func RestoreBackup(ctx context.Context, client *Client, dir string) (RestoreReport, error) {
	var report RestoreReport
	if client == nil {
		return report, fmt.Errorf("%w: a restore needs an object store client", ErrBackupInvalid)
	}
	check, err := VerifyBackup(dir)
	if err != nil {
		return report, err
	}
	report.BackupID = check.BackupID
	report.ControlPlaneSHA256 = check.ControlPlaneSHA256
	if !check.OK {
		pairing, corrupt := pairingProblems(check.Problems)
		summary := backupProblemSummary(check.Problems)
		switch {
		case pairing:
			return report, fmt.Errorf("%w: %w: %s", ErrBackupPairing, ErrBackupCorrupt, summary)
		case corrupt:
			return report, fmt.Errorf("%w: %s", ErrBackupCorrupt, summary)
		}
	}
	manifest, err := LoadBackup(dir)
	if err != nil {
		return report, err
	}
	clean := filepath.Clean(dir)
	for _, obj := range manifest.Objects {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		blobPath := backupBlobPath(clean, obj.SHA256)
		file, err := os.Open(blobPath)
		if err != nil {
			return report, fmt.Errorf("%w: open blob for %s: %v", ErrBackupCorrupt, obj.Key, err)
		}
		up, upErr := client.Upload(ctx, obj.Key, file, UploadOptions{MaxBytes: obj.Size})
		closeErr := file.Close()
		if upErr != nil {
			return report, fmt.Errorf("objectstore: restore upload %s: %w", obj.Key, upErr)
		}
		if closeErr != nil {
			return report, fmt.Errorf("objectstore: restore close blob %s: %w", obj.Key, closeErr)
		}
		if up.Size != obj.Size || up.SHA256 != obj.SHA256 {
			return report, fmt.Errorf("%w: restored %s as %d bytes sha256 %s, manifest records %d bytes sha256 %s",
				ErrBackupCorrupt, obj.Key, up.Size, up.SHA256, obj.Size, obj.SHA256)
		}
		back, err := client.Download(ctx, obj.Key, io.Discard, DownloadOptions{ExpectedSHA256: obj.SHA256})
		if err != nil {
			return report, fmt.Errorf("objectstore: restore verify %s: %w", obj.Key, err)
		}
		if back.Size != obj.Size {
			return report, fmt.Errorf("%w: restored %s reads %d bytes, manifest records %d",
				ErrChecksumMismatch, obj.Key, back.Size, obj.Size)
		}
		report.Restored++
		report.Verified++
		report.Bytes += obj.Size
	}
	return report, nil
}

// VerifyBackupAgainstStore compares the manifest with a live object store:
// every object must exist with the recorded digest, and the listed namespaces
// must not hold objects the backup does not know about. A partial namespace
// listing stops the check and returns ErrIncompleteListing with Complete false.
func VerifyBackupAgainstStore(ctx context.Context, client *Client, dir string, opts StoreVerifyOptions) (StoreCheckReport, error) {
	var report StoreCheckReport
	if client == nil {
		return report, fmt.Errorf("%w: a store check needs an object store client", ErrBackupInvalid)
	}
	manifest, err := LoadBackup(dir)
	if err != nil {
		return report, err
	}
	report.BackupID = manifest.BackupID
	known := make(map[string]bool, len(manifest.Objects))
	for _, obj := range manifest.Objects {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		known[obj.Key] = true
		report.Checked++
		back, err := client.Download(ctx, obj.Key, io.Discard, DownloadOptions{ExpectedSHA256: obj.SHA256})
		switch {
		case err == nil:
			if back.Size != obj.Size {
				report.Mismatched = append(report.Mismatched, obj.Key)
			} else {
				report.Matched++
			}
		case errors.Is(err, ErrObjectNotFound):
			report.Missing = append(report.Missing, obj.Key)
		case errors.Is(err, ErrChecksumMismatch):
			report.Mismatched = append(report.Mismatched, obj.Key)
		default:
			return report, fmt.Errorf("objectstore: store check %s: %w", obj.Key, err)
		}
	}
	extra := make(map[string]bool)
	for _, nsName := range manifest.Namespaces {
		ns := Namespace(nsName)
		listing, err := client.ListObjects(ctx, ns, ListOptions{MaxPages: opts.MaxPages, PageSize: opts.PageSize})
		if err != nil {
			return report, fmt.Errorf("objectstore: store check list %s: %w", ns, err)
		}
		if !listing.Complete {
			return report, fmt.Errorf("%w: store check %s listing is incomplete", ErrIncompleteListing, ns)
		}
		for _, listed := range listing.Objects {
			if !known[listed.Key] {
				extra[listed.Key] = true
			}
		}
	}
	for key := range extra {
		report.Extra = append(report.Extra, key)
	}
	sort.Strings(report.Extra)
	sort.Strings(report.Missing)
	sort.Strings(report.Mismatched)
	report.Complete = true
	return report, nil
}
