package main

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
	"unicode/utf8"
)

// Default unpack limits. They bound what one directory archive may cost before
// the workspace quota is reached: a single file, the whole archive, the number
// of files and how deeply entries may nest. All of them are hard limits checked
// before anything is written for the entry that would cross them.
const (
	DefaultMaxTotalBytes int64 = 256 << 20 // 256 MiB unpacked in total
	DefaultMaxFileBytes  int64 = 64 << 20  // 64 MiB for one file
	DefaultMaxFiles            = 10_000    // files in one archive
	DefaultMaxDepth            = 32        // directories below the target root
)

// UnpackOptions are the limits of one unpack. A zero field takes its default;
// a negative field is rejected.
type UnpackOptions struct {
	MaxTotalBytes int64
	MaxFileBytes  int64
	MaxFiles      int
	MaxDepth      int
}

// withDefaults fills unset limits and rejects negative ones.
func (o UnpackOptions) withDefaults() (UnpackOptions, error) {
	if o.MaxTotalBytes < 0 || o.MaxFileBytes < 0 || o.MaxFiles < 0 || o.MaxDepth < 0 {
		return UnpackOptions{}, fmt.Errorf("%w: unpack limits must not be negative", ErrUsage)
	}
	if o.MaxTotalBytes == 0 {
		o.MaxTotalBytes = DefaultMaxTotalBytes
	}
	if o.MaxFileBytes == 0 {
		o.MaxFileBytes = DefaultMaxFileBytes
	}
	if o.MaxFiles == 0 {
		o.MaxFiles = DefaultMaxFiles
	}
	if o.MaxDepth == 0 {
		o.MaxDepth = DefaultMaxDepth
	}
	return o, nil
}

// UnpackResult counts what an accepted archive produced.
type UnpackResult struct {
	Files int
	Dirs  int
	Bytes int64
}

// cleanArchiveEntry validates and normalises one tar entry name. It returns the
// workspace-relative path below the unpack target, or "" for an entry naming
// the target root itself ("./" in many archives). A leading "./" and repeated
// separators are normalised; parent references, absolute names, backslashes,
// control characters and over-long components are refused.
func cleanArchiveEntry(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("%w: an entry has an empty name", ErrUnsafeArchivePath)
	}
	if !utf8.ValidString(raw) {
		return "", fmt.Errorf("%w: an entry name is not valid UTF-8", ErrUnsafeArchivePath)
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", fmt.Errorf("%w: %q contains a backslash or NUL byte", ErrUnsafeArchivePath, raw)
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%w: %q is absolute", ErrUnsafeArchivePath, raw)
	}
	trimmed := strings.TrimRight(raw, "/")
	parts := strings.Split(trimmed, "/")
	cleaned := make([]string, 0, len(parts))
	for _, part := range parts {
		switch part {
		case "", ".":
			continue
		case "..":
			return "", fmt.Errorf("%w: %q contains a parent reference", ErrUnsafeArchivePath, raw)
		}
		if len(part) > maxComponentBytes {
			return "", fmt.Errorf("%w: %q has a component longer than %d bytes", ErrUnsafeArchivePath, raw, maxComponentBytes)
		}
		for i := 0; i < len(part); i++ {
			if part[i] < 0x20 || part[i] == 0x7f {
				return "", fmt.Errorf("%w: %q contains a control character", ErrUnsafeArchivePath, raw)
			}
		}
		cleaned = append(cleaned, part)
	}
	joined := strings.Join(cleaned, "/")
	if len(joined) > maxPathBytes {
		return "", fmt.Errorf("%w: %q is longer than %d bytes", ErrUnsafeArchivePath, raw, maxPathBytes)
	}
	return joined, nil
}

// entryKind is what a path below the unpack target was used as.
type entryKind int

const (
	kindDir entryKind = iota + 1
	kindFile
)

// Unpack extracts a tar stream into target, a fresh path below the workspace
// root, after validating every entry:
//
//   - only regular files and directories are accepted; symbolic links, hard
//     links, device nodes, FIFOs and every other entry type are refused;
//   - names must stay below the target: absolute paths and ".." are refused;
//   - a path may appear only once and may not be used as both a file and a
//     directory;
//   - the file count, total bytes, single-file length and nesting depth are
//     bounded by opts.
//
// A rejected archive leaves no target behind: everything created for it is
// removed before the error returns. Writes the workspace refuses because the
// user's quota or the disk is full are reported as ErrResourceExceeded.
func Unpack(root *os.Root, target string, archive io.Reader, opts UnpackOptions) (UnpackResult, error) {
	var result UnpackResult
	cleanTarget, err := cleanRequestPath(target)
	if err != nil {
		return result, err
	}
	limits, err := opts.withDefaults()
	if err != nil {
		return result, err
	}
	if _, exists, err := lstatOrAbsent(root, cleanTarget); err != nil {
		return result, err
	} else if exists {
		return result, fmt.Errorf("%w: %s", ErrPathExists, cleanTarget)
	}

	createdParents, err := ensureParents(root, cleanTarget, true)
	if err != nil {
		removeCreatedDirs(root, createdParents)
		return result, err
	}
	// From here on any failure discards the partial target; only a fully
	// accepted archive survives.
	fail := func(cause error) (UnpackResult, error) {
		_ = removeTree(root, cleanTarget)
		removeCreatedDirs(root, createdParents)
		return UnpackResult{}, cause
	}
	if err := root.Mkdir(cleanTarget, 0o755); err != nil {
		return fail(writeError("create directory", cleanTarget, err))
	}
	result.Dirs = 0

	// explicit records the paths named by archive headers; knownDirs records
	// every directory below the target created so far, including parents made
	// on the way to a nested entry, so a later header cannot reuse one as a
	// file.
	explicit := map[string]entryKind{}
	knownDirs := map[string]bool{}

	reader := tar.NewReader(archive)
	for {
		header, nextErr := reader.Next()
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			return fail(fmt.Errorf("%w: %v", ErrInvalidArchive, nextErr))
		}

		kind, kindErr := classifyEntry(header)
		if kindErr != nil {
			return fail(kindErr)
		}
		rel, nameErr := cleanArchiveEntry(header.Name)
		if nameErr != nil {
			return fail(nameErr)
		}
		if rel == "" {
			// An entry naming the target root, e.g. "./". It is already
			// created; anything other than a directory cannot name it.
			if kind != kindDir {
				return fail(fmt.Errorf("%w: %q is not a directory entry", ErrUnsafeArchivePath, header.Name))
			}
			continue
		}
		if depth := strings.Count(rel, "/") + 1; depth > limits.MaxDepth {
			return fail(fmt.Errorf("%w: %q nests %d levels deep, the limit is %d", ErrLimitExceeded, rel, depth, limits.MaxDepth))
		}
		if _, duplicate := explicit[rel]; duplicate {
			return fail(fmt.Errorf("%w: %q appears more than once", ErrDuplicatePath, rel))
		}

		full := cleanTarget + "/" + rel
		if kind == kindFile {
			if err := unpackFile(root, cleanTarget, full, rel, header, reader, limits, explicit, knownDirs, &result); err != nil {
				return fail(err)
			}
		} else {
			if err := unpackDir(root, cleanTarget, full, rel, explicit, knownDirs, &result); err != nil {
				return fail(err)
			}
		}
		explicit[rel] = kind
	}
	return result, nil
}

// classifyEntry accepts only regular files and directories. Everything else is
// refused by type before its payload is read.
func classifyEntry(header *tar.Header) (entryKind, error) {
	switch header.Typeflag {
	case tar.TypeReg, tar.TypeRegA:
		if header.Size < 0 {
			return 0, fmt.Errorf("%w: %q declares a negative size", ErrInvalidArchive, header.Name)
		}
		return kindFile, nil
	case tar.TypeDir:
		if header.Size != 0 {
			return 0, fmt.Errorf("%w: directory %q carries %d bytes of payload", ErrInvalidArchive, header.Name, header.Size)
		}
		return kindDir, nil
	default:
		return 0, fmt.Errorf("%w: %q is %s (%q); only regular files and directories are accepted",
			ErrUnsupportedEntry, header.Name, describeTarType(header.Typeflag), header.Typeflag)
	}
}

// describeTarType names a tar entry type for diagnostics.
func describeTarType(kind byte) string {
	switch kind {
	case tar.TypeSymlink:
		return "a symbolic link"
	case tar.TypeLink:
		return "a hard link"
	case tar.TypeChar:
		return "a character device"
	case tar.TypeBlock:
		return "a block device"
	case tar.TypeFifo:
		return "a FIFO"
	default:
		return "an unsupported entry type"
	}
}

// unpackFile writes one regular file below the target. The limit checks run
// before the file is created, and the payload is copied with an exact bound so
// a short stream is reported instead of leaving a silently truncated file.
func unpackFile(root *os.Root, target, full, rel string, header *tar.Header, payload io.Reader, limits UnpackOptions, explicit map[string]entryKind, knownDirs map[string]bool, result *UnpackResult) error {
	if header.Size > limits.MaxFileBytes {
		return fmt.Errorf("%w: %q is %d bytes, the single-file limit is %d", ErrLimitExceeded, rel, header.Size, limits.MaxFileBytes)
	}
	if result.Files+1 > limits.MaxFiles {
		return fmt.Errorf("%w: the archive holds more than %d files", ErrLimitExceeded, limits.MaxFiles)
	}
	if header.Size > limits.MaxTotalBytes-result.Bytes {
		return fmt.Errorf("%w: the archive expands beyond %d bytes", ErrLimitExceeded, limits.MaxTotalBytes)
	}

	if err := ensureArchiveDirs(root, target, parentOf(rel), knownDirs, result); err != nil {
		return err
	}
	if knownDirs[rel] {
		return fmt.Errorf("%w: %q is already a directory", ErrConflict, rel)
	}
	if prior, ok := explicit[rel]; ok && prior == kindDir {
		return fmt.Errorf("%w: %q is already a directory", ErrConflict, rel)
	}

	file, err := root.OpenFile(full, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return writeError("create file", rel, err)
	}
	written, copyErr := io.CopyN(file, payload, header.Size)
	if copyErr != nil {
		_ = file.Close()
		if errors.Is(copyErr, io.EOF) || errors.Is(copyErr, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%w: %q ends after %d of %d bytes", ErrInvalidArchive, rel, written, header.Size)
		}
		return writeError("write", rel, copyErr)
	}
	if err := file.Close(); err != nil {
		return writeError("close", rel, err)
	}
	result.Files++
	result.Bytes += written
	return nil
}

// unpackDir creates one directory entry (or accepts the directory an earlier
// nested entry already caused to be created).
func unpackDir(root *os.Root, target, full, rel string, explicit map[string]entryKind, knownDirs map[string]bool, result *UnpackResult) error {
	if prior, ok := explicit[rel]; ok && prior == kindFile {
		return fmt.Errorf("%w: %q is already a file", ErrConflict, rel)
	}
	if err := ensureArchiveDirs(root, target, parentOf(rel), knownDirs, result); err != nil {
		return err
	}
	if knownDirs[rel] {
		return nil
	}
	if err := root.Mkdir(full, 0o755); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("%w: %q exists and is not a directory", ErrConflict, rel)
		}
		return writeError("create directory", rel, err)
	}
	knownDirs[rel] = true
	result.Dirs++
	return nil
}

// ensureArchiveDirs creates the directory chain between the target root and
// one entry, recording every directory it makes. The chain was validated by
// cleanArchiveEntry, so every component is a plain name below the target.
func ensureArchiveDirs(root *os.Root, target, relDir string, knownDirs map[string]bool, result *UnpackResult) error {
	if relDir == "" {
		return nil
	}
	parts := strings.Split(relDir, "/")
	rel := ""
	for _, part := range parts {
		if rel == "" {
			rel = part
		} else {
			rel += "/" + part
		}
		if knownDirs[rel] {
			continue
		}
		full := target + "/" + rel
		info, exists, err := lstatOrAbsent(root, full)
		if err != nil {
			return err
		}
		if exists {
			if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
				return fmt.Errorf("%w: %q is in the way of a directory", ErrConflict, rel)
			}
			knownDirs[rel] = true
			continue
		}
		if err := root.Mkdir(full, 0o755); err != nil {
			return writeError("create directory", rel, err)
		}
		knownDirs[rel] = true
		result.Dirs++
	}
	return nil
}

// parentOf returns everything before the last separator, or "" when the path
// has no separator.
func parentOf(path string) string {
	if index := strings.LastIndexByte(path, '/'); index >= 0 {
		return path[:index]
	}
	return ""
}
