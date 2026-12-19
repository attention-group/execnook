package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// Import commands publish one verified stream at a workspace path without ever
// exposing a partial result:
//
//	sandbox-fs import-file <target> <staging> <sha256> <size>
//	sandbox-fs import-archive <target> <staging> <sha256> <size>
//
// <staging> is a workspace-relative sibling path the service assigned to this
// operation. The helper streams stdin into it, compares the received length
// and SHA-256 with the declared values, and only then renames it to <target>.
// A file replaces an existing regular file atomically; a directory archive is
// published only at a path that does not exist yet. Every rejection removes
// what the attempt staged, so the old target (if any) is untouched.
//
//	sandbox-fs discard <path>
//
// discards a staging path left by an interrupted attempt. It is idempotent so
// recovery can call it without knowing whether the helper already cleaned up.

// importDigestPattern is the declared SHA-256: 64 lowercase hex digits.
var importDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// importArgs is the parsed command line of an import command.
type importArgs struct {
	target  string
	staging string
	digest  string
	size    int64
}

// parseImportArgs validates the four arguments of import-file and
// import-archive. Both paths must be clean workspace-relative paths and
// distinct: publishing a staging path onto itself would defeat the atomic
// replace, so it is a malformed request rather than a workspace outcome.
func parseImportArgs(args []string) (importArgs, error) {
	var parsed importArgs
	if len(args) != 4 {
		return parsed, fmt.Errorf("%w: an import takes <target> <staging> <sha256> <size>", ErrUsage)
	}
	target, err := cleanRequestPath(args[0])
	if err != nil {
		return parsed, err
	}
	staging, err := cleanRequestPath(args[1])
	if err != nil {
		return parsed, err
	}
	if target == staging {
		return parsed, fmt.Errorf("%w: the staging path %s is the target", ErrUsage, target)
	}
	if !importDigestPattern.MatchString(args[2]) {
		return parsed, fmt.Errorf("%w: %q is not a lowercase SHA-256 digest", ErrUsage, args[2])
	}
	size, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil || size < 0 {
		return parsed, fmt.Errorf("%w: %q is not a non-negative byte count", ErrUsage, args[3])
	}
	return importArgs{target: target, staging: staging, digest: args[2], size: size}, nil
}

// importFile publishes stdin as the regular file target. The data is written
// to staging first; only a stream whose byte count and SHA-256 match the
// declaration is renamed over target. A target that exists as anything other
// than a regular file is a conflict, and a stream that fails or mismatches
// leaves target untouched.
func importFile(root *os.Root, rootPath string, in importArgs, stdin io.Reader) error {
	// Reject an obvious target conflict before consuming the upload.
	if err := checkFileImportTarget(root, in.target); err != nil {
		return err
	}
	if _, exists, err := lstatOrAbsent(root, in.staging); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("%w: staging path %s already exists", ErrPathExists, in.staging)
	}

	createdTarget, err := ensureParents(root, in.target, true)
	if err != nil {
		removeCreatedDirs(root, createdTarget)
		return err
	}
	createdStaging, err := ensureParents(root, in.staging, true)
	if err != nil {
		removeCreatedDirs(root, createdStaging)
		removeCreatedDirs(root, createdTarget)
		return err
	}
	fail := func(cause error) error {
		_ = root.Remove(in.staging)
		removeCreatedDirs(root, createdStaging)
		removeCreatedDirs(root, createdTarget)
		return cause
	}

	file, err := root.OpenFile(in.staging, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return fail(writeError("create staging file", in.staging, err))
	}
	digest := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(file, digest), stdin)
	if copyErr != nil {
		_ = file.Close()
		return fail(writeError("write", in.staging, copyErr))
	}
	// Flush the staged bytes before the rename makes them visible, so a crash
	// cannot publish a name whose content is still only in the page cache.
	if syncErr := file.Sync(); syncErr != nil {
		_ = file.Close()
		return fail(writeError("sync", in.staging, syncErr))
	}
	if closeErr := file.Close(); closeErr != nil {
		return fail(writeError("close", in.staging, closeErr))
	}
	if err := checkDeclaration(written, hex.EncodeToString(digest.Sum(nil)), in); err != nil {
		return fail(err)
	}

	// The target was checked before the stream; check it again right before
	// the rename so a directory or link that appeared meanwhile is not
	// replaced by a file.
	if err := checkFileImportTarget(root, in.target); err != nil {
		return fail(err)
	}
	if err := renameWithinRoot(root, rootPath, in.staging, in.target); err != nil {
		return fail(writeError("publish", in.target, err))
	}
	return nil
}

// checkFileImportTarget accepts an absent target or an existing regular file;
// a directory, symbolic link or other entry cannot be replaced by a file
// import and is reported as a conflict.
func checkFileImportTarget(root *os.Root, target string) error {
	info, exists, err := lstatOrAbsent(root, target)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s is a symbolic link", ErrConflict, target)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: %s is %s", ErrConflict, target, describeMode(info.Mode()))
	}
	return nil
}

// importArchive unpacks a tar stream into the fresh staging directory, checks
// the declared length and SHA-256 of the whole stream, and publishes the
// directory at target, which must not exist. Any rejection removes the
// staging tree, including the parents the attempt created for it.
func importArchive(root *os.Root, rootPath string, in importArgs, stdin io.Reader) error {
	// Fail fast when target is already taken; the check is repeated right
	// before the rename because publishing must never replace an existing
	// directory (even an empty one).
	if _, exists, err := lstatOrAbsent(root, in.target); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("%w: %s already exists", ErrPathExists, in.target)
	}
	if _, exists, err := lstatOrAbsent(root, in.staging); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("%w: staging path %s already exists", ErrPathExists, in.staging)
	}

	// Remember which parents were absent before the attempt, so a failure
	// after the unpack still removes every directory this import created.
	createdParents := append(missingParents(root, in.target), missingParents(root, in.staging)...)

	stream := &digestReader{r: stdin, hash: sha256.New()}
	if _, err := Unpack(root, in.staging, stream, UnpackOptions{}); err != nil {
		return err
	}
	fail := func(cause error) error {
		_ = removeTree(root, in.staging)
		for i := len(createdParents) - 1; i >= 0; i-- {
			_ = root.Remove(createdParents[i])
		}
		return cause
	}
	// Unpack stops at the tar end-of-archive marker; drain the rest so the
	// declared digest covers the complete staged object.
	if _, err := io.Copy(io.Discard, stream); err != nil {
		return fail(fmt.Errorf("read %s: %w", in.staging, err))
	}
	if err := checkDeclaration(stream.n, stream.sum(), in); err != nil {
		return fail(err)
	}

	if _, exists, err := lstatOrAbsent(root, in.target); err != nil {
		return fail(err)
	} else if exists {
		return fail(fmt.Errorf("%w: %s already exists", ErrPathExists, in.target))
	}
	// Unpack created the staging parents; an explicit check keeps the publish
	// safe when a caller staged the archive elsewhere in the workspace.
	created, err := ensureParents(root, in.target, true)
	if err != nil {
		return fail(err)
	}
	if err := renameWithinRoot(root, rootPath, in.staging, in.target); err != nil {
		removeCreatedDirs(root, created)
		return fail(writeError("publish", in.target, err))
	}
	return nil
}

// missingParents lists the parent directories of rel that do not exist yet,
// in creation order. A failed import removes exactly these entries again.
func missingParents(root *os.Root, rel string) []string {
	parts := strings.Split(rel, "/")
	if len(parts) < 2 {
		return nil
	}
	var missing []string
	prefix := ""
	for _, part := range parts[:len(parts)-1] {
		if prefix == "" {
			prefix = part
		} else {
			prefix += "/" + part
		}
		if _, exists, err := lstatOrAbsent(root, prefix); err == nil && !exists {
			missing = append(missing, prefix)
		}
	}
	return missing
}

// checkDeclaration compares what arrived with what the import declared.
func checkDeclaration(received int64, digest string, in importArgs) error {
	if received == in.size && digest == in.digest {
		return nil
	}
	return fmt.Errorf("%w: %s received %d bytes with sha256 %s, declared %d bytes with sha256 %s",
		ErrContentMismatch, in.target, received, digest, in.size, in.digest)
}

// renameWithinRoot atomically renames one validated entry to another inside
// the workspace. Go 1.24's os.Root has no Rename, so confinement is enforced by
// resolving both sides through the root first: every parent must be a real
// directory and the source must not be a symbolic link. The rename itself is a
// plain os.Rename of the two validated names below the root path.
func renameWithinRoot(root *os.Root, rootPath, from, to string) error {
	if _, err := ensureParents(root, from, false); err != nil {
		return err
	}
	if _, err := ensureParents(root, to, false); err != nil {
		return err
	}
	info, exists, err := lstatOrAbsent(root, from)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: %s", ErrNotFound, from)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s is a symbolic link", ErrInvalidPath, from)
	}
	return os.Rename(filepath.Join(rootPath, filepath.FromSlash(from)), filepath.Join(rootPath, filepath.FromSlash(to)))
}

// discardWorkspacePath removes a staging path left behind by an interrupted
// attempt. A path that is already absent is not an error.
func discardWorkspacePath(root *os.Root, rel string) error {
	_, exists, err := lstatOrAbsent(root, rel)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if err := removeTree(root, rel); err != nil {
		return writeError("discard", rel, err)
	}
	return nil
}

// digestReader hashes and counts every byte read through it, including bytes
// a tar reader leaves behind after the end-of-archive marker.
type digestReader struct {
	r    io.Reader
	hash hash.Hash
	n    int64
}

func (d *digestReader) Read(p []byte) (int, error) {
	n, err := d.r.Read(p)
	if n > 0 {
		d.n += int64(n)
		_, _ = d.hash.Write(p[:n])
	}
	return n, err
}

func (d *digestReader) sum() string {
	return hex.EncodeToString(d.hash.Sum(nil))
}
